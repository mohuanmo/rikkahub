package me.rerere.rikkahub.data.sync.p2p

import android.util.Log
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.withContext
import me.rerere.rikkahub.data.datastore.SyncConfig
import me.rerere.rikkahub.data.db.dao.SyncDAO
import me.rerere.rikkahub.data.db.entity.SyncCursorEntity
import me.rerere.rikkahub.data.db.entity.SyncEventEntity

private const val TAG = "SyncRepository"

/**
 * 本地删除上报口：只写删除标记，不写真正的删除动作。
 * ConversationRepository 依赖这个接口，避免反向依赖 SyncClient 造成 DI 环。
 */
interface SyncDeleteReporter {
    suspend fun reportLocalDelete(conversationId: String, title: String, deletedAt: Long)
}

/**
 * 同步内核：追加日志 + 按 epoch 的 ACK 游标 + 幂等去重 + 补差。
 *
 * 所有写操作经 DAO 的 IGNORE 冲突策略实现幂等；
 * 拉取用 (epoch, afterSeq) 只取增量，不重传全量；
 * 收到的文件类事件先过 SandboxGuard 二次校验（客户端标记不可信）。
 */
class SyncRepository(
    private val dao: SyncDAO,
    private val config: () -> SyncConfig,
    private val deviceName: () -> String,
    private val enabled: () -> Boolean = { true },
) : SyncDeleteReporter {
    /**
     * 收到对端事件并幂等落库后的消费回调（由 DI 注入 SyncEventConsumer）。
     * 只回调真正被接受的增量事件，重复推送不会重复应用。
     */
    var onIncomingEvents: suspend (List<SyncEventEntity>) -> Unit = {}

    /**
     * 本地新落库事件流（SSE 端点订阅它做实时推送）。
     * 用有界缓冲 + DROP_OLDEST：SSE 慢消费者不能拖垮生成主流程；
     * 掉队事件由 SSE 连接建立时的「按游标回放」补齐，不依赖这条流保证不丢。
     */
    private val _localEvents = MutableSharedFlow<SyncEventEntity>(
        // 保留最近一批：消除「SSE 回放完成」到「实时订阅建立」之间新事件无人接收的竞态。
        // 新订阅者会先收到 replay 缓冲，配合 lastSeq 去重，不会漏也不会重复上屏。
        replay = 512,
        extraBufferCapacity = 512,
        onBufferOverflow = BufferOverflow.DROP_OLDEST,
    )
    val localEvents: SharedFlow<SyncEventEntity> = _localEvents.asSharedFlow()

    /**
     * 当前订阅本机 SSE 流的对端数量（正常双设备为 0 或 1）。
     * SSE 端点连接时 +1、断开时 -1；A 端实时推送据此判断：
     * 有订阅走 SSE，无订阅改走 HTTP 分段兜底，避免 SSE 没连上时流式增量全丢。
     */
    private val sseSubscribers = java.util.concurrent.atomic.AtomicInteger(0)
    val sseSubscriberCount: Int get() = sseSubscribers.get()
    fun sseSubscriberJoined() { sseSubscribers.incrementAndGet() }
    fun sseSubscriberLeft() { if (sseSubscribers.get() > 0) sseSubscribers.decrementAndGet() }

    /** 本地追加一条事件并分配 (epoch, seq) */
    suspend fun append(
        sessionId: String,
        kind: String,
        payload: String,
        path: String = "",
    ): SyncEventEntity? = withContext(Dispatchers.IO) {
        // 文件类事件先过闸门；沙箱标记不可仅信客户端
        if (path.isNotBlank()) {
            val cfg = config()
            if (!SandboxGuard.canSync(path, cfg.sandboxSyncEnabled, cfg.sandboxConfirmed)) {
                Log.w(TAG, "append blocked by sandbox guard: $path")
                return@withContext null
            }
        }
        val event = runCatching {
            dao.appendWithSeq(
                sessionId = sessionId,
                kind = kind,
                payload = payload,
                device = deviceName(),
                path = path,
                sandbox = SandboxGuard.isSandbox(path),
            )
        }.onFailure { Log.e(TAG, "append failed", it) }.getOrNull()
        // 仅广播本机新产生的事件；SSE 端点据此实时推给对端。
        // tryEmit 非阻塞，SSE 慢/未连接都不会影响生成主流程。
        if (event != null) _localEvents.tryEmit(event)
        event
    }

    /**
     * 删除不同步：只追加一条删除标记，对端收到后弹确认，绝不自动删除。
     * 同步关闭时完全不写事件，避免用户关掉同步还留下痕迹。
     */
    override suspend fun reportLocalDelete(
        conversationId: String,
        title: String,
        deletedAt: Long,
    ) {
        if (!enabled()) return
        append(
            sessionId = conversationId,
            kind = SyncMirror.KIND_DELETE_MARK,
            payload = SyncPayloadCodec.encodeDeleteMark(deletedAt, title),
        )
    }

    /** 接收结果：accepted 是真正新落库的条数；cursor 是本批已处理的最大 seq（含被拒绝的） */
    data class IncomingResult(val accepted: Int, val cursor: Long)

    /** 接收对端推送的批次，逐条幂等落库 */
    suspend fun applyIncomingDetailed(events: List<SyncEventEntity>): IncomingResult = withContext(Dispatchers.IO) {
        val cfg = config()
        var accepted = 0
        val newlyApplied = ArrayList<SyncEventEntity>(events.size)
        events.forEach { event ->
            // 服务端二次校验：即使客户端 sandbox=false，路径命中沙箱也要拦
            if (event.path.isNotBlank() &&
                !SandboxGuard.canSync(event.path, cfg.sandboxSyncEnabled, cfg.sandboxConfirmed)
            ) {
                Log.w(TAG, "incoming blocked by sandbox guard: ${event.path}")
                return@forEach
            }
            val normalized = event.copy(sandbox = SandboxGuard.isSandbox(event.path))
            if (dao.insertEvent(normalized) >= 0) {
                accepted++
                newlyApplied += normalized
            }
        }
        // 只对真正落库的新事件驱动会话应用，重复推送不会重复应用（幂等）
        if (newlyApplied.isNotEmpty()) {
            runCatching { onIncomingEvents(newlyApplied) }
                .onFailure { Log.w(TAG, "incoming consumer failed", it) }
        }
        // 游标必须覆盖整批：被沙箱闸门拒绝的事件也不能被无限重推
        IncomingResult(accepted, events.maxOfOrNull { it.seq } ?: 0L)
    }

    /** 兼容旧调用方：只关心新落库条数 */
    suspend fun applyIncoming(events: List<SyncEventEntity>): Int = applyIncomingDetailed(events).accepted

    /** 回放某 epoch 在游标之后的事件 */
    suspend fun pullAfter(epoch: Int, afterSeq: Long, limit: Int = 500): List<SyncEventEntity> =
        withContext(Dispatchers.IO) { dao.queryAfter(epoch, afterSeq, limit) }

    /** 上报/更新对端 ACK 游标 */
    suspend fun ack(peerId: String, epoch: Int, ackedSeq: Long) = withContext(Dispatchers.IO) {
        dao.upsertCursor(SyncCursorEntity(peerId, epoch, ackedSeq))
    }

    suspend fun getCursor(peerId: String, epoch: Int) =
        withContext(Dispatchers.IO) { dao.getCursor(peerId, epoch) }

    /** 当前最大 epoch（接管时 +1） */
    suspend fun currentEpoch(): Int = withContext(Dispatchers.IO) { dao.maxEpoch() }

    /** 接管时需要补差/续写的未完成会话 */
    suspend fun unfinishedSessions(): List<String> =
        withContext(Dispatchers.IO) { dao.unfinishedSessions() }

    /** 定期清理超过保留期的日志，避免无限增长 */
    suspend fun purge(retentionDays: Int = 30): Int = withContext(Dispatchers.IO) {
        dao.purgeBefore(System.currentTimeMillis() - retentionDays * 24L * 60 * 60 * 1000)
    }
}
