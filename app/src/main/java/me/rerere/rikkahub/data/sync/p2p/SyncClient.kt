package me.rerere.rikkahub.data.sync.p2p

import android.util.Log
import android.util.Base64
import io.ktor.client.HttpClient
import io.ktor.client.call.body
import io.ktor.client.engine.okhttp.OkHttp
import io.ktor.client.plugins.contentnegotiation.ContentNegotiation
import io.ktor.client.request.get
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsBytes
import io.ktor.http.ContentType
import io.ktor.http.HttpMethod
import io.ktor.http.contentType
import io.ktor.serialization.kotlinx.json.json
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import me.rerere.rikkahub.data.db.entity.SyncEventEntity
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.sse.EventSource
import okhttp3.sse.EventSourceListener
import okhttp3.sse.EventSources
import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlinx.serialization.KSerializer
import me.rerere.rikkahub.data.datastore.SettingsStore
import me.rerere.rikkahub.data.datastore.SyncRole
import me.rerere.rikkahub.utils.JsonInstant
import me.rerere.rikkahub.web.routes.AuxApplyResult
import me.rerere.rikkahub.web.routes.ChunkCountResponse
import me.rerere.rikkahub.web.routes.DiffRequestDto
import me.rerere.rikkahub.web.routes.DiffResponseDto
import me.rerere.rikkahub.web.routes.MergeRequestDto
import me.rerere.rikkahub.web.routes.PairCompleteRequest
import me.rerere.rikkahub.web.routes.PairCompleteResponse
import me.rerere.rikkahub.web.routes.PairIdentityResponse
import me.rerere.rikkahub.web.routes.SyncEventDto
import me.rerere.rikkahub.web.routes.SyncPushRequest
import me.rerere.rikkahub.web.routes.SyncPushResult
import me.rerere.rikkahub.web.routes.UrgentUserRequest
import me.rerere.rikkahub.web.routes.SummaryResponse
import java.util.concurrent.TimeUnit

private const val TAG = "SyncClient"
/**
 * 定时对账兜底间隔：从 30s 调到最小可用档 3s。实时增量已由 SSE + 用户问题直推承担，
 * 定时对账只做最终一致性兜底；3s 在双设备局域网下不会忙循环（有串行门 + 摘要指纹比对，
 * 无差异时只有两次轻量 HTTP），但能把偶发丢事件的补齐延迟从 30s 压到 3s。
 */
private const val RECONCILE_INTERVAL_MS = 3_000L
private const val CHUNK_SIZE = 50
/**
 * 同一轮对账内并行处理不同对话的 worker 数。
 * 选择 3：两台手机双端热备场景下足够加速，又不会把对端 Ktor/Room 打爆。
 * 同一对话内部仍然按 chunk index 串行，避免并发 merge 同一分支造成顺序问题。
 */
private const val MAX_PARALLEL_SYNC_WORKERS = 3
/** 单轮对账看门狗：HTTP 层已有超时，这里兜底防止任何异常挂起把串行门永久占住。 */
private const val RECONCILE_WATCHDOG_MS = 5 * 60_000L

/**
 * 同步客户端：定时摘要对账 + 按需分块传输 + 流式实时推送 + ACK 补差。
 *
 * 安全门禁：
 * - 只连「已配对 deviceId」的对端；未配对设备绝不交换数据；
 * - 每个同步请求 HMAC 签名 + body AES-GCM 密文（[SyncWire]），AAD 绑定请求身份；
 * - 配对动作 [pairWithPeer] 只在用户手动确认后触发。
 *
 * 连接目标来自 mDNS 发现的 peer.address:peer.port，无固定端口。
 * 双主防护：只有 active 设备推送本地生成流。
 */
class SyncClient(
    private val scope: CoroutineScope,
    private val discovery: SyncDiscovery,
    private val mergeService: SyncMergeService,
    private val auxService: SyncAuxService,
    private val repository: SyncRepository,
    private val settingsStore: SettingsStore,
    private val status: SyncStatus,
    private val pairingStore: SyncPairingStore,
    private val isActiveProvider: () -> Boolean,
) {
    private val http = HttpClient(OkHttp) {
        engine {
            config {
                connectTimeout(3, TimeUnit.SECONDS)
                readTimeout(20, TimeUnit.SECONDS)
                writeTimeout(20, TimeUnit.SECONDS)
            }
        }
        install(ContentNegotiation) { json(JsonInstant) }
    }

    /**
     * SSE 长连接专用：读超时为 0（服务端心跳保活）。
     * 连接超时比普通控制面（3s）放宽到 5s：对端刚重启/换端口时 mDNS 地址可能仍在刷新，
     * 3s 容易在弱网下建连失败；长连接一旦建立就靠心跳保活，多等 2s 只发生在建连瞬间。
     */
    private val sseHttp = OkHttpClient.Builder()
        .connectTimeout(5, TimeUnit.SECONDS)
        .readTimeout(0, TimeUnit.MILLISECONDS)
        .writeTimeout(20, TimeUnit.SECONDS)
        .build()
    private val sseFactory = EventSources.createFactory(sseHttp)

    /** 每台对端当前活动的 SSE 连接；重连前先取消旧的，避免多条连接重复推。 */
    private val sseSources = ConcurrentHashMap<String, EventSource>()
    /** 收到的实时事件按 sessionId 串行落库+应用，避免并发打乱 token 顺序。 */
    private val sseInbox = Channel<SyncEventEntity>(Channel.UNLIMITED)

    @Volatile
    private var running = false

    /**
     * 对账串行门：手动/定时/对端上线/前台恢复/生成结束可能同时触发，
     * 不能让两次 reconcileOnce 同时跑，否则会重复拉取同一批对话。
     * 门外的触发最多排队一次，当前这轮结束后再补跑一次即可收敛。
     */
    private val reconcileRunning = AtomicBoolean(false)
    private val reconcileQueued = AtomicBoolean(false)

    private fun runReconcileSerialized() {
        scope.launch {
            if (!reconcileRunning.compareAndSet(false, true)) {
                reconcileQueued.set(true)
                return@launch
            }
            try {
                do {
                    reconcileQueued.set(false)
                    runCatching {
                        val finished = withTimeoutOrNull(RECONCILE_WATCHDOG_MS) { reconcileOnce() }
                        if (finished == null) {
                            val message = "同步超时，已自动释放任务槽"
                            Log.e(TAG, message)
                            status.update { s ->
                                s.copy(syncing = false, stats = s.stats.copy(lastError = message))
                            }
                            progress(SyncStatus.SyncPhase.ERROR, 0, 0, message)
                        }
                    }.onFailure { Log.w(TAG, "reconcile error", it) }
                } while (reconcileQueued.get())
            } finally {
                // 先取出排队标志再放行，避免触发刚好落在循环判断与 finally 之间被吞掉
                val runAgain = reconcileQueued.getAndSet(false)
                reconcileRunning.set(false)
                if (runAgain) runReconcileSerialized()
            }
        }
    }

    /**
     * 双端整轮对账单发起者：避免 A 拉 B、B 同时拉 A 形成互拉循环。
     * 规则双方可独立算出同一结果：active 优先 -> PRIMARY 优先 -> AUTO 用 deviceId 平局。
     * SSE / urgent / live chunk 不经过这里，实时通道不受影响。
     */
    private fun shouldInitiateReconcile(): Boolean {
        val pairing = pairingStore.paired() ?: return true
        if (isActiveProvider()) return true
        return when (settingsStore.settingsFlow.value.syncConfig.role) {
            SyncRole.PRIMARY -> true
            SyncRole.SECONDARY -> false
            SyncRole.AUTO -> pairingStore.selfId < pairing.peerId
        }
    }

    /** 非发起端手动点同步：只请求发起端跑一轮，不自己重复拉全量 */
    private fun requestPeerReconcile() {
        scope.launch {
            val peer = trustedPeer() ?: return@launch
            val baseUrl = "http://${peer.address}:${peer.port}/sync/v2"
            runCatching {
                encPost(
                    "$baseUrl/reconcile/kick", "/sync/v2/reconcile/kick",
                    AuxApplyResult(true), AuxApplyResult.serializer(), AuxApplyResult.serializer(),
                )
            }.onFailure { Log.w(TAG, "kick peer reconcile failed: ${it.message}") }
        }
    }

    private fun selfName(): String {
        val cfg = settingsStore.settingsFlow.value.syncConfig
        return cfg.deviceName.ifBlank { android.os.Build.MODEL }
    }

    /** 只在对账阶段/分块边界更新，避免流式高频写入导致 UI 频繁重组 */
    private fun progress(
        phase: SyncStatus.SyncPhase,
        completed: Int = 0,
        total: Int = 0,
        detail: String = "",
        stage: String = "",
        currentItem: String = "",
        activeWorkers: Int = 0,
    ) {
        status.update { s ->
            val percent = syncProgressPercent(phase, completed, total, s.progress.percent)
            val next = SyncStatus.SyncProgress(
                phase, completed, total, detail, percent,
                stage = stage, currentItem = currentItem, activeWorkers = activeWorkers,
            )
            if (s.progress == next) s else s.copy(progress = next)
        }
    }

    /** 只把真正待处理的差异暴露给 UI；IN_SYNC 与旧包分块迁移（不走指纹相等）不进入待处理列表 */
    private fun statusDiffs(diffs: List<ConversationDiffDto>): List<SyncStatus.ConversationDiff> =
        diffs.filter { it.kind != DiffKindDto.IN_SYNC && !it.legacyFormat }.map { d ->
            SyncStatus.ConversationDiff(
                conversationId = d.conversationId,
                title = d.title,
                kind = when (d.kind) {
                    DiffKindDto.MISSING_ON_SELF -> SyncStatus.DiffKind.MISSING_ON_SELF
                    DiffKindDto.MISSING_ON_PEER -> SyncStatus.DiffKind.MISSING_ON_PEER
                    DiffKindDto.CONTENT_DIFF -> SyncStatus.DiffKind.CONTENT_DIFF
                    DiffKindDto.META_DIFF -> SyncStatus.DiffKind.META_DIFF
                    DiffKindDto.SELECTION_DIFF -> SyncStatus.DiffKind.SELECTION_DIFF
                    DiffKindDto.IN_SYNC -> SyncStatus.DiffKind.IN_SYNC
                },
                updateAt = d.updateAt,
                nodeCount = d.nodeCount,
                totalBytes = d.totalBytes,
            )
        }

    /** 已配对且确实在线的对端；三路发现拿不到时用缓存地址兜底；未配对一律 null */
    private fun trustedPeer(): SyncDiscovery.PeerInfo? {
        val pairing = pairingStore.paired() ?: return null
        return discovery.resolvePeer(
            peerId = pairing.peerId,
            cachedAddress = pairing.lastAddress,
            cachedPort = pairing.lastPort,
            cachedName = pairing.peerName,
        )
    }

    fun start() {
        if (running) return
        running = true
        scope.launch { reconcileLoop() }
        // 实时增量改由 SSE 长连接推送（带断线回放兜底），不再每秒轮询 push，
        // 省资源且更低延迟；对账仍保留做最终一致性 HTTP 验调。
        scope.launch { sseConsumeLoop() }
        scope.launch { sseSubscribeLoop() }
        Log.i(TAG, "started")
    }

    fun stop() {
        running = false
        debounceJob?.cancel()
        debounceJob = null
        reconcileQueued.set(false)
        // 关闭所有 SSE 连接，避免开关关闭后仍持有长连接。
        // 推进代次 + 排空信号：cancel 触发的 onClosed 不能残留到下次 start。
        sseGeneration.incrementAndGet()
        while (sseDisconnected.tryReceive().isSuccess) { /* drain */ }
        sseSources.values.forEach { runCatching { it.cancel() } }
        sseSources.clear()
        progress(SyncStatus.SyncPhase.IDLE)
        Log.i(TAG, "stopped")
    }

    /**
     * 立即触发一次对账（设置页手动同步按钮 / 对端生成结束）；与定时对账串行，避免重复拉取。
     * [force] 只给对端 kick 使用：收到请求的一方直接执行，避免双方互相 kick 成环。
     */
    fun reconcileNow(force: Boolean = false) {
        if (!force && !shouldInitiateReconcile()) {
            requestPeerReconcile()
            return
        }
        runReconcileSerialized()
    }

    /**
     * 单对话「主动刷新」（用户在对话页点刷新按钮触发）。
     *
     * 双端实时对账：请求对端算本对话指纹序列 → 本端也算 → 退避式二分定位第一处分歧 →
     * 只补发差异消息 → 两端再各算一次确认一致。全程更新 conversationRefresh 进度。
     * 与全局 reconcile 共用串行门，避免并发重复拉取同一批消息。
     */
    fun refreshConversationNow(conversationId: String) {
        if (!settingsStore.settingsFlow.value.syncEnabled) return
        if (pairingStore.paired() == null) return
        scope.launch {
            if (!reconcileRunning.compareAndSet(false, true)) {
                reconcileQueued.set(true)
                return@launch
            }
            try {
                withTimeoutOrNull(RECONCILE_WATCHDOG_MS) {
                    refreshConversationOnce(conversationId)
                } ?: run {
                    refreshProgress(conversationId, 100, "失败", success = false)
                }
            } finally {
                val runAgain = reconcileQueued.getAndSet(false)
                reconcileRunning.set(false)
                if (runAgain) runReconcileSerialized()
            }
        }
    }

    /** 主动刷新进度：stage 用简短文案，UI 只显示一行「同步消息 N%」 */
    private fun refreshProgress(
        conversationId: String,
        percent: Int,
        stage: String,
        active: Boolean = true,
        success: Boolean = false,
    ) {
        status.update { s ->
            s.copy(
                conversationRefresh = SyncStatus.ConversationRefresh(
                    conversationId = conversationId,
                    active = active,
                    percent = percent.coerceIn(0, 100),
                    stage = stage,
                    success = success,
                )
            )
        }
    }

    private suspend fun refreshConversationOnce(conversationId: String) {
        val peer = trustedPeer()
        if (peer == null) {
            refreshProgress(conversationId, 100, "失败", success = false)
            return
        }
        val baseUrl = "http://${peer.address}:${peer.port}/sync/v2"
        val pairing = pairingStore.paired() ?: run {
            refreshProgress(conversationId, 100, "失败", success = false)
            return
        }
        // 让对端也记下本端地址，双向缓存兜底
        pairingStore.rememberPeerEndpoint(pairing.peerId, peer.address, peer.port)

        refreshProgress(conversationId, 5, "比对中")
        val localProbe = mergeService.conversationProbe(conversationId)
        // /probe 返回的是「对端自己」的指纹序列；本端同时握有两端序列即可本地比对，
        // 不能把 remoteProbe 发给对端 /probe/compare——那会让对端拿它自己跟它自己比，
        // 结果永远 inSync、pull/push 全空，主动刷新形同虚设。
        val remoteProbe: ConversationProbe = encPost(
            "$baseUrl/probe", "/sync/v2/probe",
            localProbe, ConversationProbe.serializer(), ConversationProbe.serializer(),
        )
        refreshProgress(conversationId, 20, "比对中")

        // 退避比对在本端完成（视角：本端 SELF）
        // pullIds = 对端有、本端缺/不同 → 从对端拉取；pushIds = 本端有、对端缺/不同 → 推给对端
        val divergence = ConversationDivergence.firstDivergence(
            localProbe.messages.map { MsgFp(it.id, it.fingerprint) },
            remoteProbe.messages.map { MsgFp(it.id, it.fingerprint) },
        )
        refreshProgress(conversationId, 35, "定位差异")

        val pullIds = divergence.pullIds
        val pushIds = divergence.pushIds
        val total = pullIds.size + pushIds.size
        if (total == 0) {
            // 已经一致，无需传输
            finishRefresh(conversationId, remoteProbe, baseUrl)
            return
        }

        var done = 0
        // 拉取：对端有的消息，逐条取回并合并落库（退避式：只取差异 id）
        val remoteById = remoteProbe.messages.associateBy { it.id }
        for (id in pullIds) {
            val m = remoteById[id] ?: run { done++; continue }
            runCatching {
                val payload = encGet(
                    "$baseUrl/message?id=${enc(conversationId)}&nodeId=${enc(m.nodeId)}&messageId=${enc(id)}",
                    "/sync/v2/message", MessagePayloadDto.serializer(),
                )
                if (payload != null) {
                    mergeService.applyMessagePayload(payload, pairing.peerName)
                }
            }.onFailure { Log.w(TAG, "refresh pull $id failed: ${it.message}") }
            done++
            refreshProgress(conversationId, 35 + (done * 50 / total), "同步中")
        }

        // 推送：本端有而对端缺的消息，逐条推给对端合并
        for (id in pushIds) {
            val payload = mergeService.messagePayload(conversationId, nodeIdOf(localProbe = localProbe, remoteProbe = remoteProbe, id = id), id)
            if (payload != null) {
                runCatching {
                    encPost(
                        "$baseUrl/merge-message", "/sync/v2/merge-message",
                        payload, MessagePayloadDto.serializer(), MergeAck.serializer(),
                    )
                }.onFailure { Log.w(TAG, "refresh push $id failed: ${it.message}") }
            }
            done++
            refreshProgress(conversationId, 35 + (done * 50 / total), "同步中")
        }

        finishRefresh(conversationId, remoteProbe = localProbeAfterPush(conversationId), baseUrl = baseUrl)
    }

    /** 补发后二次确认：两端再算一次指纹，一致则完成 */
    private suspend fun finishRefresh(conversationId: String, remoteProbe: ConversationProbe, baseUrl: String) {
        refreshProgress(conversationId, 88, "校验中")
        val confirmLocal = mergeService.conversationProbe(conversationId)
        val confirmRemote: ConversationProbe = runCatching {
            val remote: ConversationProbe = encPost(
                "$baseUrl/probe", "/sync/v2/probe",
                confirmLocal, ConversationProbe.serializer(), ConversationProbe.serializer(),
            )
            remote
        }.getOrDefault(remoteProbe)
        val a = confirmLocal.messages.map { MsgFp(it.id, it.fingerprint) }
        val b = confirmRemote.messages.map { MsgFp(it.id, it.fingerprint) }
        val consistent = ConversationDivergence.firstDivergence(a, b).inSync
        refreshProgress(
            conversationId,
            100,
            if (consistent) "已同步" else "完成",
            active = false,
            success = consistent,
        )
        status.update { s ->
            s.copy(stats = s.stats.copy(lastSyncAt = System.currentTimeMillis()))
        }
    }

    /** 从本地 probe 找某消息所属 nodeId */
    private fun nodeIdOf(localProbe: ConversationProbe, remoteProbe: ConversationProbe, id: String): String =
        localProbe.messages.firstOrNull { it.id == id }?.nodeId
            ?: remoteProbe.messages.firstOrNull { it.id == id }?.nodeId.orEmpty()

    private suspend fun localProbeAfterPush(conversationId: String): ConversationProbe =
        mergeService.conversationProbe(conversationId)

    /**
     * 对端地址/端口变化（同设备杀进程重启换随机端口）时主动重连 SSE。
     *
     * 发一个断线信号唤醒阻塞中的 sseSubscribeLoop：它会丢弃旧连接、
     * 用 discovery.peers 里的新地址立刻重建。代次机制保证旧连接 onClosed
     * 不会污染新一轮；若当前正在 delay 等待，CONFLATED channel 只保留最新信号。
     */
    fun reconnectSse() {
        if (!running) return
        sseDisconnected.trySend(Unit)
    }

    /**
     * 故障接管：新 epoch 下先为未完成会话写续写标记，再立刻补差对账。
     * 续写标记通过实时事件推给对端，双端都会再对账一次，形成选举闭环。
     */
    fun takeover(newEpoch: Int) {
        scope.launch {
            status.update { s ->
                s.copy(epoch = newEpoch, isActive = true, stats = s.stats.copy(lastError = ""))
            }
            runCatching {
                val sessions = repository.unfinishedSessions()
                sessions.forEach { sessionId ->
                    repository.append(sessionId, SyncMirror.KIND_STATUS, "resume:$sessionId")
                }
                if (sessions.isNotEmpty()) {
                    Log.i(TAG, "takeover resume marked: ${sessions.size}")
                }
            }.onFailure { Log.w(TAG, "takeover mark failed", it) }
            runReconcileSerialized()
        }
    }

    // ---- 多触发点防抖：流式高频写入不能每次都全量对账 ----
    @Volatile
    private var debounceJob: Job? = null
    private val lastTriggerAt = AtomicLong(0L)

    /**
     * 轻量触发对账：本地写入/对端上线/前台恢复等高频事件都走这里。
     * - 800ms 防抖合并突发写入；
     * - 普通触发距离上次对账不足 3s 直接跳过，避免高频事件把对端打爆；
     * - force=true 只保留防抖、跳过 3s 节流，用于「生成结束后原文必须到对端」这类关键节点；
     * - 所有触发最终都进串行门，不会并行重复拉取。
     */
    fun scheduleReconcile(delayMs: Long = 150L, force: Boolean = false) {
        if (!settingsStore.settingsFlow.value.syncEnabled) return
        if (pairingStore.paired() == null) return
        debounceJob?.cancel()
        debounceJob = scope.launch {
            delay(delayMs)
            val now = System.currentTimeMillis()
            // 节流从 3s 压到 500ms：多次触发仍进串行门，不会并行重复拉取。
            if (!force && now - lastTriggerAt.get() < 500L) return@launch
            lastTriggerAt.set(now)
            runReconcileSerialized()
        }
    }

    // ---------- 加密 wire 收发 ----------

    /** GET：加签 -> 发请求 -> 解密响应体，全程无明文落盘。 */
    private suspend fun <T> encGet(url: String, signPath: String, serializer: KSerializer<T>): T {
        var stamp: SyncAuth.Stamp? = null
        val response = http.get(url) {
            stamp = SyncAuth.apply(this, HttpMethod.Get, signPath, pairingStore)
        }
        val s = stamp ?: error("not paired")
        return SyncWire.decodeResponse(response.bodyAsBytes(), serializer, s, pairingStore)
    }

    /** POST：加签 -> 单次序列化+加密 body -> 发请求 -> 解密响应体。 */
    private suspend fun <T> encPost(
        url: String,
        signPath: String,
        requestBody: Any,
        bodySerializer: KSerializer<*>,
        responseSerializer: KSerializer<T>,
    ): T {
        var stamp: SyncAuth.Stamp? = null
        val response = http.post(url) {
            stamp = SyncAuth.apply(this, HttpMethod.Post, signPath, pairingStore)
            @Suppress("UNCHECKED_CAST")
            SyncWire.seal(this, requestBody, bodySerializer as KSerializer<Any>, stamp!!, pairingStore)
        }
        val s = stamp ?: error("not paired")
        return SyncWire.decodeResponse(response.bodyAsBytes(), responseSerializer, s, pairingStore)
    }

    /**
     * 用户问题直推：A 点发送的瞬间调用，把用户问题 POST 到 B 的免检测端点，
     * 让 B 立即上屏（不依赖 SSE 是否已连、不等对账节流）。fire-and-forget，
     * 失败静默降级到既有 SSE/对账链路，绝不阻塞本地发送主流程。
     */
    fun pushUrgentUser(
        conversationId: String,
        messageId: String,
        nodeId: String,
        createdAt: String,
        text: String,
        assistantId: String,
    ) {
        if (!settingsStore.settingsFlow.value.syncEnabled) return
        if (pairingStore.paired() == null) return
        scope.launch {
            val peer = trustedPeer() ?: run {
                Log.w(TAG, "urgent push skipped: no trusted peer")
                return@launch
            }
            val baseUrl = "http://${peer.address}:${peer.port}"
            val body = UrgentUserRequest(conversationId, messageId, nodeId, createdAt, text, assistantId)
            runCatching {
                encPost(
                    "$baseUrl/sync/push/urgent",
                    "/sync/push/urgent",
                    body,
                    UrgentUserRequest.serializer(),
                    SyncPushResult.serializer(),
                )
            }.onSuccess { result ->
                Log.i(TAG, "urgent user pushed: accepted=${result.accepted}")
            }.onFailure { Log.w(TAG, "urgent push failed (fallback to SSE/reconcile): ${it.message}") }
        }
    }

    /**
     * HTTP 分段兜底：SSE 未连上时，把逐条实时事件（thinking/answer/tool/status/done 等）
     * 通过加密 POST 推给对端，走与 SSE 相同的幂等落库 + 消费链路。
     *
     * 这是「SSE 主通道」的降级路径：仅在 A 端发现无对端订阅 SSE 时调用，
     * 避免 SSE 已连时双发浪费；但即便双发，B 端靠 (epoch,seq,sessionId) 唯一索引
     * 与 messageId+eventType+seq 去重，也不会重复上屏。fire-and-forget，
     * 失败静默（定时对账最终兜底），绝不阻塞生成主流程。
     */
    fun pushLiveChunk(entity: SyncEventEntity) {
        if (!settingsStore.settingsFlow.value.syncEnabled) return
        if (pairingStore.paired() == null) return
        scope.launch {
            val peer = trustedPeer() ?: return@launch
            val baseUrl = "http://${peer.address}:${peer.port}"
            val dto = SyncEventDto(
                epoch = entity.epoch,
                seq = entity.seq,
                sessionId = entity.sessionId,
                kind = entity.kind,
                payload = entity.payload,
                device = entity.device,
                path = entity.path,
                sandbox = entity.sandbox,
                ts = entity.ts,
            )
            val body = SyncPushRequest(listOf(dto))
            runCatching {
                encPost(
                    "$baseUrl/sync/push/live",
                    "/sync/push/live",
                    body,
                    SyncPushRequest.serializer(),
                    SyncPushResult.serializer(),
                )
            }.onSuccess { result ->
                if (result.accepted > 0) {
                    status.update { s ->
                        s.copy(stats = s.stats.copy(streamEventsPushed = s.stats.streamEventsPushed + result.accepted))
                    }
                }
            }.onFailure { Log.w(TAG, "live chunk push failed (fallback to reconcile): ${it.message}") }
        }
    }

    /**
     * 用户手动配对：A 屏幕显示 6 位码 → B 输入码 → 这里向 A 的匿名配对接口握手。
     * 配对握手本身明文（建立信任前没有密钥），不交换任何对话内容。
     */
    suspend fun pairWithPeer(code: String): Pair<String, Boolean> {
        val peer = discovery.peers.values.firstOrNull()
            ?: return "未发现设备，请确认两台设备都已开启同步并处于同一 WiFi" to false
        val baseUrl = "http://${peer.address}:${peer.port}"
        return try {
            val identity: PairIdentityResponse = http.get("$baseUrl/pair/identity").body()
            val result: PairCompleteResponse = http.post("$baseUrl/pair/complete") {
                contentType(ContentType.Application.Json)
                setBody(PairCompleteRequest(code, pairingStore.selfId, selfName()))
            }.body()
            if (result.ok && result.secret.isNotBlank()) {
                pairingStore.savePairing(result.deviceId, result.deviceName, result.secret)
                status.update { s -> s.copy(paired = true, pairedPeerId = result.deviceId, pairedPeerName = result.deviceName) }
                "已与 ${result.deviceName}（${result.deviceId.take(8)}）配对" to true
            } else {
                "配对失败：${result.message}" to false
            }
        } catch (e: Exception) {
            Log.w(TAG, "pair failed", e)
            "配对失败：${e.message.orEmpty()}" to false
        }
    }

    private suspend fun reconcileLoop() {
        while (currentCoroutineContext().isActive && running) {
            delay(RECONCILE_INTERVAL_MS)
            if (!settingsStore.settingsFlow.value.syncEnabled) continue
            if (!shouldInitiateReconcile()) continue
            runReconcileSerialized()
        }
    }

    /** 主对账：配对门禁 -> 摘要交换 -> 差异四类 -> 拉取/推送 -> 收敛校验 */
    private suspend fun reconcileOnce(): Boolean {
        if (!settingsStore.settingsFlow.value.syncEnabled) {
            status.update { it.copy(syncing = false) }
            progress(SyncStatus.SyncPhase.IDLE)
            return false
        }
        val pairing = pairingStore.paired()
        status.update { s ->
            s.copy(
                syncing = true,
                paired = pairing != null,
                pairedPeerId = pairing?.peerId.orEmpty(),
                pairedPeerName = pairing?.peerName.orEmpty(),
                stats = s.stats.copy(lastError = ""),
            )
        }
        if (pairing == null) {
            Log.w(TAG, "reconcile: not paired yet")
            status.update { it.copy(syncing = false) }
            progress(SyncStatus.SyncPhase.ERROR, 0, 0, "尚未配对")
            return false
        }
        val peer = trustedPeer()
        if (peer == null) {
            Log.w(TAG, "reconcile: paired peer not online")
            status.update { it.copy(syncing = false) }
            // 对账失败不改 peerAlive：在线与否由心跳去抖器裁决，避免同步阶段污染心跳显示。
            progress(SyncStatus.SyncPhase.ERROR, 0, 0, "已配对设备不在线")
            return false
        }
        val baseUrl = "http://${peer.address}:${peer.port}/sync/v2"

        status.update {
            it.copy(
                syncing = true,
                progress = SyncStatus.SyncProgress(SyncStatus.SyncPhase.SUMMARY, 0, 1, "准备交换摘要", 0),
                peers = discovery.peers.values.map { p ->
                    SyncStatus.Peer(p.name, p.deviceId, p.address, p.port, p.lastSeen)
                },
            )
        }

        return try {
            // 1) 交换摘要（每份摘要独立密文帧）
            val remoteSummaries = encGet("$baseUrl/summary", "/sync/v2/summary", SummaryResponse.serializer()).summaries
            val localSummaries = mergeService.localSummaries()
            progress(SyncStatus.SyncPhase.SUMMARY, 1, 1, "摘要 ${remoteSummaries.size} 项")

            // 2) 双方各自算差异（本机视角）
            val diffs = mergeService.diffWithRemote(remoteSummaries)
            val pendingDiffs = statusDiffs(diffs)
            status.update { it.copy(diffs = pendingDiffs) }

            progress(SyncStatus.SyncPhase.DIFF, 1, 1, "发现 ${pendingDiffs.size} 项差异")

            // 让对端也知道本机摘要
            encPost("$baseUrl/diff", "/sync/v2/diff", DiffRequestDto(localSummaries), DiffRequestDto.serializer(), DiffResponseDto.serializer())

            val peerName = pairing.peerName.ifBlank { peer.name }

            // 3) 拉取：MISSING_ON_SELF 按分块拉取并在本机合并（旧版曾误把拉到的块 POST 回对端，本机永远没收到）
            val toPull = diffs.filter {
                it.kind == DiffKindDto.MISSING_ON_SELF || (it.legacyFormat && it.kind == DiffKindDto.CONTENT_DIFF)
            }
            val legacyIds = diffs.filter { it.legacyFormat }.map { it.conversationId }.toSet()
            val pullPlans = toPull.mapNotNull { d ->
                val count = encGet(
                    "$baseUrl/chunk-count?id=${d.conversationId}&size=$CHUNK_SIZE",
                    "/sync/v2/chunk-count", ChunkCountResponse.serializer(),
                ).count
                if (count > 0) d to count else null
            }
            val pullTotal = pullPlans.sumOf { it.second }
            val pullDone = AtomicInteger(0)
            if (pullTotal > 0) progress(SyncStatus.SyncPhase.PULL, 0, pullTotal, "准备拉取")
            // 不同对话可并行拉取；同一对话内部按 index 串行，避免同分支 chunks 乱序落库。
            pullPlans.mapLimited(MAX_PARALLEL_SYNC_WORKERS) { (d, count) ->
                var pullOk = true
                for (i in 0 until count) {
                    val chunk = encGet(
                        "$baseUrl/chunk?id=${d.conversationId}&index=$i&size=$CHUNK_SIZE",
                        "/sync/v2/chunk", ConversationChunkDto.serializer(),
                    )
                    val ack = mergeService.acceptChunk(chunk, peerName)
                    if (!ack.ok) {
                        pullOk = false
                        Log.w(TAG, "local merge rejected: ${ack.message}")
                        break
                    }
                    val done = pullDone.incrementAndGet()
                    progress(
                        SyncStatus.SyncPhase.PULL, done, pullTotal, "${d.title} ${i + 1}/$count",
                        stage = "拉取", currentItem = d.title,
                        activeWorkers =                     pullPlans.size.coerceAtMost(MAX_PARALLEL_SYNC_WORKERS),
                    )
                }
                // 旧版对端：拉完后把本端内容也推回对端做双向并集合并，并记录旧式指纹基线
                if (pullOk && d.legacyFormat) {
                    pushWholeConversationChunks(d, baseUrl)
                    mergeService.recordLegacySyncBaseline(d.conversationId, remoteFingerprintOf(remoteSummaries, d.conversationId))
                } else if (pullOk && d.conversationId in legacyIds) {
                    mergeService.recordLegacySyncBaseline(d.conversationId, remoteFingerprintOf(remoteSummaries, d.conversationId))
                }
            }

            // 4) 推送：本机独有 -> 逐块推给对端（幂等）
            val toPush = diffs.filter { it.kind == DiffKindDto.MISSING_ON_PEER }
            val pushPlans = toPush.map { d -> d to mergeService.chunkCountOf(d.conversationId, CHUNK_SIZE) }
            val pushTotal = pushPlans.sumOf { it.second }
            val pushDone = AtomicInteger(0)
            if (pushTotal > 0) progress(SyncStatus.SyncPhase.PUSH, 0, pushTotal, "准备推送")
            // 推送同样按对话并行；chunkOf 对每个会话内部仍按 index 顺序读取。
            pushPlans.mapLimited(MAX_PARALLEL_SYNC_WORKERS) { (d, count) ->
                for (i in 0 until count) {
                    val chunk = mergeService.chunkOf(d.conversationId, i, CHUNK_SIZE) ?: break
                    val ack = encPost(
                        "$baseUrl/merge", "/sync/v2/merge",
                        MergeRequestDto(chunk, selfName()), MergeRequestDto.serializer(), MergeAck.serializer(),
                    )
                    if (!ack.ok) {
                        Log.w(TAG, "push rejected: ${ack.message}")
                        break
                    }
                    val done = pushDone.incrementAndGet()
                    progress(
                        SyncStatus.SyncPhase.PUSH, done, pushTotal, "${d.title} ${i + 1}/$count",
                        stage = "推送", currentItem = d.title,
                        activeWorkers = pushPlans.size.coerceAtMost(MAX_PARALLEL_SYNC_WORKERS),
                    )
                }
            }

            // 4.5) 内容不同：逐级下钻，只补真正不同的段落/片段。
            // 三类差异之间互不依赖，用受控并发并行处理不同对话；同一对话内部仍按段/消息串行，
            // 避免并发 merge 同一分支乱序。并发上限用 MAX_PARALLEL_SYNC_WORKERS 保护对端。
            val toDeep = diffs.filter { it.kind == DiffKindDto.CONTENT_DIFF && !it.legacyFormat }
            toDeep.mapLimited(MAX_PARALLEL_SYNC_WORKERS) { d ->
                runCatching { reconcileChangedConversation(d, baseUrl) }
                    .onFailure { Log.w(TAG, "deep reconcile failed: ${d.conversationId}", it) }
            }

            // 4.6) 仅元数据不同：拉会话元数据做 LWW 裁决，不拉正文
            val toMeta = diffs.filter { it.kind == DiffKindDto.META_DIFF }
            toMeta.mapLimited(MAX_PARALLEL_SYNC_WORKERS) { d ->
                runCatching { reconcileMetaDiff(d, baseUrl) }
                    .onFailure { Log.w(TAG, "meta reconcile failed: ${d.conversationId}", it) }
            }

            // 4.7) 仅选中分支不同：只拉选择状态对应的节点，不把正文差异误判成内容差异
            val toSelection = diffs.filter { it.kind == DiffKindDto.SELECTION_DIFF }
            toSelection.mapLimited(MAX_PARALLEL_SYNC_WORKERS) { d ->
                runCatching { reconcileSelectionDiff(d, baseUrl) }
                    .onFailure { Log.w(TAG, "selection reconcile failed: ${d.conversationId}", it) }
            }

            // 4.9) 辅助配置 / 记忆 / 技能：摘要比对 + LWW 逐字段裁决
            runCatching { reconcileAux(baseUrl) }
                .onFailure { Log.w(TAG, "aux reconcile failed", it) }

            // 5) 收敛校验
            progress(SyncStatus.SyncPhase.VERIFY, 0, 1, "校验收敛")
            val after = encGet("$baseUrl/summary", "/sync/v2/summary", SummaryResponse.serializer()).summaries
            val remainingDiffs = statusDiffs(mergeService.diffWithRemote(after))
            val remain = remainingDiffs.size
            status.update { s ->
                s.copy(
                    syncing = false,
                    diffs = remainingDiffs,
                    stats = s.stats.copy(lastSyncAt = System.currentTimeMillis(), lastError = ""),
                )
            }
            progress(
                SyncStatus.SyncPhase.DONE,
                1,
                1,
                if (remain == 0) "完成，已一致" else "完成，剩余差异 $remain",
            )
            Log.i(TAG, "reconcile done: pulled=${toPull.size} pushed=${toPush.size} remaining=$remain")
            true
        } catch (e: Exception) {
            Log.w(TAG, "reconcile failed: ${e.message}", e)
            status.update { s -> s.copy(syncing = false, stats = s.stats.copy(lastError = e.message.orEmpty())) }
            progress(SyncStatus.SyncPhase.ERROR, 0, 0, e.message.orEmpty())
            false
        }
    }

    /**
     * 对话内容不同时的逐级下钻：
     * 列表级摘要已确认不同 → 段落级摘要 → 片段级摘要 → 只拉不同片段；
     * 段落变化过大或校验失败才回退整段拉取，避免整份对话被重复复制。
     */
    private suspend fun reconcileChangedConversation(d: ConversationDiffDto, baseUrl: String) {
        val remoteNodes = encGet(
            "$baseUrl/node-summaries?id=${d.conversationId}",
            "/sync/v2/node-summaries", NodeSummariesResponse.serializer(),
        ).summaries
        val localNodes = mergeService.nodeSummaries(d.conversationId).summaries.associateBy { it.id }
        val changedNodeIds = remoteNodes.filter { localNodes[it.id]?.fingerprint != it.fingerprint }
        val total = changedNodeIds.size
        if (total > 0) progress(SyncStatus.SyncPhase.PULL, 0, total, "${d.title} 段落 0/$total")
        var changed = 0

        for (rn in changedNodeIds) {
            val ln = localNodes[rn.id]
            val countDiff = kotlin.math.abs((ln?.messageCount ?: 0) - rn.messageCount)
            var nodeApplied = false

            if (ln == null || countDiff > 2) {
                nodeApplied = pullWholeNode(d.conversationId, rn.id, baseUrl)
            } else {
                val remoteMessages = encGet(
                    "$baseUrl/message-summaries?id=${d.conversationId}&nodeId=${rn.id}",
                    "/sync/v2/message-summaries", MessageSummariesResponse.serializer(),
                ).summaries
                val localMessages = mergeService.messageSummaries(d.conversationId, rn.id)
                    .summaries.associateBy { it.id }
                val different = remoteMessages.filter { localMessages[it.id]?.fingerprint != it.fingerprint }

                if (different.size > 4) {
                    nodeApplied = pullWholeNode(d.conversationId, rn.id, baseUrl)
                } else {
                    // 锚点用户消息优先；其余按时间正序补生成元数据与流式片段
                    val ordered = different.sortedWith(
                        compareByDescending<MessageSummaryDto> { it.role.equals("User", ignoreCase = true) }
                            .thenBy { it.createdAt }
                    )
                    for (rm in ordered) {
                        val payload = encGet(
                            "$baseUrl/message?id=${d.conversationId}&nodeId=${rn.id}&messageId=${rm.id}",
                            "/sync/v2/message", MessagePayloadDto.serializer(),
                        )
                        val ack = mergeService.applyMessagePayload(payload, localPeerName())
                        if (ack.ok) changed++
                    }
                }

                // 段落摘要校验：不一致就回退整段补全，保证最终收敛
                val localAfter = mergeService.nodeSummaries(d.conversationId).summaries.associateBy { it.id }
                if (localAfter[rn.id]?.fingerprint != rn.fingerprint) {
                    nodeApplied = pullWholeNode(d.conversationId, rn.id, baseUrl)
                }
            }

            if (nodeApplied) changed++
            progress(
                SyncStatus.SyncPhase.PULL,
                changed.coerceAtMost(total).coerceAtLeast(0),
                total.coerceAtLeast(1),
                "${d.title} 段落 $changed/$total",
            )
        }
    }

    /** 仅元数据差异：拉对端 meta 后在本地走 LWW 合并，不触碰正文（旧实现误发回对端） */
    private suspend fun reconcileMetaDiff(d: ConversationDiffDto, baseUrl: String) {
        val meta = encGet(
            "$baseUrl/meta?id=${d.conversationId}",
            "/sync/v2/meta", ConversationMetaDto.serializer(),
        )
        mergeService.applyMetaPayload(meta, localPeerName())
    }

    private fun localPeerName(): String = pairingStore.paired()?.peerName.orEmpty()

    private fun remoteFingerprintOf(
        summaries: List<ConversationSummaryDto>,
        conversationId: String,
    ): String = summaries.firstOrNull { it.id == conversationId }?.fingerprint.orEmpty()

    /** 把本机某对话全部 chunks 推给对端做幂等并集合并（用于旧端双向升级） */
    private suspend fun pushWholeConversationChunks(d: ConversationDiffDto, baseUrl: String) {
        val count = mergeService.chunkCountOf(d.conversationId, CHUNK_SIZE)
        for (i in 0 until count) {
            val chunk = mergeService.chunkOf(d.conversationId, i, CHUNK_SIZE) ?: break
            encPost(
                "$baseUrl/merge", "/sync/v2/merge",
                MergeRequestDto(chunk, selfName()), MergeRequestDto.serializer(), MergeAck.serializer(),
            )
        }
    }

    /** 仅分支选择差异：按 node 的 selectionFingerprint 找出真正不同的节点，只补这些节点 */
    private suspend fun reconcileSelectionDiff(d: ConversationDiffDto, baseUrl: String) {
        val remoteNodes = encGet(
            "$baseUrl/node-summaries?id=${d.conversationId}",
            "/sync/v2/node-summaries", NodeSummariesResponse.serializer(),
        ).summaries
        val localNodes = mergeService.nodeSummaries(d.conversationId).summaries.associateBy { it.id }
        val changed = remoteNodes.filter { rn ->
            rn.selectionFingerprint.isNotBlank() &&
                localNodes[rn.id]?.selectionFingerprint != rn.selectionFingerprint
        }
        for (rn in changed) pullWholeNode(d.conversationId, rn.id, baseUrl)
    }

    private suspend fun pullWholeNode(conversationId: String, nodeId: String, baseUrl: String): Boolean {
        val payload = encGet(
            "$baseUrl/node?id=$conversationId&nodeId=$nodeId",
            "/sync/v2/node", NodePayloadDto.serializer(),
        )
        val ack = mergeService.applyNodePayload(payload, localPeerName())
        return ack.ok
    }

    /**
     * 辅助配置对账：摘要比对 -> 只拉真正不同的配置/记忆/技能。
     *
     * 配置信封本地 apply 走 [SyncAuxService.applyConfig] 的字段级 LWW，
     * 两端各自拉对端信封后按 (ts, deviceId) 裁决，最终收敛到"最后改动"的版本；
     * assistantId 与当前选中模型根本不在 DTO 内，绝不会被切换。
     */
    private suspend fun reconcileAux(baseUrl: String) {
        val remote = encGet(
            "$baseUrl/aux/summary", "/sync/v2/aux/summary", AuxSummaryDto.serializer(),
        )
        val local = auxService.summary()

        // 配置：指纹不同才取对端信封并在本地做 LWW 裁决
        if (remote.configFingerprint != local.configFingerprint) {
            val envelope = encGet(
                "$baseUrl/aux/config", "/sync/v2/aux/config", ConfigEnvelopeDto.serializer(),
            )
            if (auxService.applyConfig(envelope)) bumpAuxApplied()
        }

        // 记忆：按 (assistantId, path) 指纹比对，远端更新才拉
        val localMem = local.memories.associateBy { it.assistantId to it.path }
        for (rm in remote.memories) {
            val lm = localMem[rm.assistantId to rm.path]
            if (lm == null || lm.fingerprint != rm.fingerprint || rm.updatedAt > lm.updatedAt) {
                val url = "$baseUrl/aux/memory?assistantId=${enc(rm.assistantId)}&path=${enc(rm.path)}"
                runCatching {
                    val file = encGet(url, "/sync/v2/aux/memory", MemorySyncDto.serializer())
                    if (auxService.applyMemory(file)) bumpAuxApplied()
                }.onFailure { Log.w(TAG, "aux memory pull failed: ${rm.path}", it) }
            }
        }

        // 技能：按 path 指纹比对，远端更新才拉
        val localSkill = local.skills.associateBy { it.path }
        for (rs in remote.skills) {
            val ls = localSkill[rs.path]
            if (ls == null || ls.fingerprint != rs.fingerprint || rs.updatedAt > ls.updatedAt) {
                val url = "$baseUrl/aux/skill?path=${enc(rs.path)}"
                runCatching {
                    val file = encGet(url, "/sync/v2/aux/skill", SkillSyncDto.serializer())
                    if (auxService.applySkill(file)) bumpAuxApplied()
                }.onFailure { Log.w(TAG, "aux skill pull failed: ${rs.path}", it) }
            }
        }

        // 记忆整理进度：摘要直接带全量（每对话仅 id+时间戳），对端取 max 合并。
        // 最后使用设备做完梦后，另一台据此跳过已整理对话，不会重复做梦。
        if (remote.consolidations.isNotEmpty()) {
            runCatching {
                if (auxService.applyConsolidationProgresses(remote.consolidations)) bumpAuxApplied()
            }.onFailure { Log.w(TAG, "aux consolidation apply failed", it) }
        }
    }

    private fun enc(value: String): String = java.net.URLEncoder.encode(value, "UTF-8")

    private fun bumpAuxApplied() {
        status.update { s ->
            s.copy(stats = s.stats.copy(auxItemsApplied = s.stats.auxItemsApplied + 1))
        }
    }

    // ---------- SSE 实时流（接收对端逐字增量） ----------

    /** 断线信号：EventSource 的 onFailure/onClosed 唤醒订阅循环重连。 */
    private val sseDisconnected = Channel<Unit>(Channel.CONFLATED)

    /**
     * 连接代次：每轮建连 +1。EventSource 的 onClosed/onFailure 只有当代次仍等于建连时
     * 的代次才允许发断线信号。否则「主动 cancel 旧连接」触发的 onClosed 会残留一个信号，
     * 让下一轮刚连上就被自己的旧信号砍断，形成 800ms 建连即断的死循环——逐字流式
     * 永远建立不起来，B 端只能靠结束时的整段对账拿数据，表现为「等几秒才显示」。
     */
    private val sseGeneration = AtomicLong(0L)

    /**
     * SSE 独立游标 key，避免与对账阶段的其他 ACK 游标混用。
     * 双设备场景同一时刻只有一个配对对端，用固定 key 避免 mDNS 名与
     * 用户设置的设备名不一致导致两边 key 对不上、重连反复全量回放。
     */
    private val SSE_CURSOR_KEY = "sse:peer"

    /**
     * 串行消费 SSE 帧：解密 -> 幂等落库 -> 应用会话。
     * 单协程消费保证 token 按 seq 顺序追加，不会因为并发回调打乱显示顺序。
     */
    private suspend fun sseConsumeLoop() {
        for (entity in sseInbox) {
            if (!currentCoroutineContext().isActive) break
            runCatching {
                val result = repository.applyIncomingDetailed(listOf(entity))
                if (result.accepted > 0) {
                    status.update { s ->
                        s.copy(stats = s.stats.copy(streamEventsApplied = s.stats.streamEventsApplied + result.accepted))
                    }
                }
                // 推进 SSE 游标：断线重连后从此处回放，覆盖窗口期
                repository.ack(SSE_CURSOR_KEY, 0, entity.seq)
            }.onFailure { Log.w(TAG, "sse apply error: ${it.message}") }
        }
    }

    /**
     * 订阅对端 SSE 流：连接建立时带本地游标 after，服务端先把窗口期事件回放补齐，
     * 再推实时增量。断线后自动重连并从持久化游标续传。
     */
    private suspend fun sseSubscribeLoop() {
        while (currentCoroutineContext().isActive && running) {
            if (!settingsStore.settingsFlow.value.syncEnabled || pairingStore.paired() == null) {
                delay(1000L)
                continue
            }
            val peer = trustedPeer()
            if (peer == null) {
                delay(1000L)
                continue
            }
            val pairing = pairingStore.paired() ?: run { delay(1000L); continue }
            val after = runCatching {
                repository.getCursor(SSE_CURSOR_KEY, 0)?.ackedSeq ?: 0L
            }.getOrDefault(0L)
            val ts = System.currentTimeMillis()
            val nonce = UUID.randomUUID().toString()
            val stamp = SyncAuth.Stamp("GET", "/sync/stream", ts, nonce, pairingStore.selfId)
            val sig = SyncAuth.sign(pairing.secret, "GET", "/sync/stream", ts, nonce)
            val request = Request.Builder()
                .url("http://${peer.address}:${peer.port}/sync/stream?after=$after")
                .header(SyncAuth.HEADER_DEVICE_ID, pairingStore.selfId)
                .header(SyncAuth.HEADER_TS, ts.toString())
                .header(SyncAuth.HEADER_NONCE, nonce)
                .header(SyncAuth.HEADER_SIG, sig)
                .build()

            val key = SyncCrypto.keyOf(pairing.secret)
            // 建连前先排空上一轮遗留的断线信号（尤其上一轮 source.cancel() 触发的 onClosed）。
            // 不清空的话新连接会被旧信号立刻打断，陷入建连即断的死循环。
            while (sseDisconnected.tryReceive().isSuccess) { /* drain stale signals */ }
            val myGeneration = sseGeneration.incrementAndGet()
            var connected = false
            val listener = object : EventSourceListener() {
                override fun onOpen(eventSource: EventSource, response: okhttp3.Response) {
                    connected = true
                    Log.i(TAG, "sse connected: ${peer.name} after=$after gen=$myGeneration")
                }

                override fun onEvent(eventSource: EventSource, id: String?, type: String?, data: String) {
                    runCatching {
                        val wire = Base64.decode(data, Base64.NO_WRAP)
                        val plain = SyncCrypto.open(key, wire, stamp.aad())
                        val dto = JsonInstant.decodeFromString(SyncEventDto.serializer(), String(plain, StandardCharsets.UTF_8))
                        val entity = SyncEventEntity(
                            epoch = dto.epoch, seq = dto.seq, sessionId = dto.sessionId,
                            kind = dto.kind, payload = dto.payload, device = dto.device,
                            path = dto.path, sandbox = dto.sandbox, ts = dto.ts,
                        )
                        sseInbox.trySend(entity)
                    }.onFailure { Log.w(TAG, "sse frame decode error: ${it.message}") }
                }

                override fun onClosed(eventSource: EventSource) {
                    if (sseGeneration.get() != myGeneration) return
                    Log.i(TAG, "sse closed: ${peer.name}")
                    sseDisconnected.trySend(Unit)
                }

                override fun onFailure(eventSource: EventSource, t: Throwable?, response: okhttp3.Response?) {
                    if (sseGeneration.get() != myGeneration) return
                    if (connected) Log.w(TAG, "sse disconnected: ${peer.name} ${t?.message ?: response?.code}")
                    sseDisconnected.trySend(Unit)
                }
            }

            val source = sseFactory.newEventSource(request, listener)
            sseSources[peer.name] = source
            // 阻塞等待断线信号（EventSource 自带心跳保活，正常长连接不会返回）
            runCatching { sseDisconnected.receive() }
            // 先推进代次，让本轮 cancel 触发的 onClosed 被忽略，再真正断开连接。
            sseGeneration.incrementAndGet()
            sseSources.remove(peer.name)
            runCatching { source.cancel() }
            // 退避重连：从 800ms 压到 300ms，仍保留退避避免对端关闭时忙循环
            delay(300L)
        }
    }

    fun close() {
        sseSources.values.forEach { runCatching { it.cancel() } }
        sseSources.clear()
        http.close()
        sseHttp.dispatcher.executorService.shutdown()
    }
}
