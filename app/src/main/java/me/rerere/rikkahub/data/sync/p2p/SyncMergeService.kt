package me.rerere.rikkahub.data.sync.p2p

import android.util.Log
import kotlinx.serialization.Serializable
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import kotlinx.datetime.LocalDateTime
import kotlinx.datetime.TimeZone
import kotlinx.datetime.toInstant
import me.rerere.ai.core.MessageRole
import me.rerere.ai.ui.UIMessage
import me.rerere.rikkahub.data.datastore.SettingsStore
import me.rerere.rikkahub.data.db.dao.ConversationDAO
import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.model.MessageNode
import me.rerere.rikkahub.data.repository.ConversationRepository
import me.rerere.rikkahub.utils.JsonInstant
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import kotlin.uuid.Uuid

private const val TAG = "SyncMergeService"

/** 对话摘要（§5.2 阶段一：只传 id/名称/时间戳/指纹/体量，不传正文） */
@Serializable
data class ConversationSummaryDto(
    val id: String,
    val title: String,
    val updateAt: Long,
    val createAt: Long,
    val fingerprint: String,
    val nodeCount: Int,
    val totalBytes: Long,
    // 新增三段指纹用于对账归因；缺省时用总指纹兜底，兼容旧包
    val metaFingerprint: String = "",
    val contentFingerprint: String = "",
    val selectionFingerprint: String = "",
    /** 语义指纹算法版本：新包为 scu-v2；旧包未写字段时默认空串，触发升级迁移 */
    val canonVersion: String = "",
)

@Serializable
data class ConversationMetaDto(
    val id: String,
    val assistantId: String,
    val title: String,
    val createAt: Long,
    val updateAt: Long,
    val isPinned: Boolean,
    val customSystemPrompt: String,
    val chatSuggestions: String,
    val modeInjectionIds: String,
    val lorebookIds: String,
    val workspaceCwd: String,
    val folderId: String,
    val config: String,
    val deviceName: String = "",
    val fingerprint: String = "",
    val titleAt: Long = 0L,
    val titleDevice: String = "",
)

@Serializable
data class NodeDto(
    val id: String,
    val selectIndex: Int,
    val messagesJson: String,
    val selectAt: Long = 0L,
    val selectDevice: String = "",
)

/** 对话的一个分块：元数据 + 部分节点；chunkCount 为总分块数 */
@Serializable
data class ConversationChunkDto(
    val meta: ConversationMetaDto,
    val nodes: List<NodeDto>,
    val chunkIndex: Int,
    val chunkCount: Int,
)

@Serializable
enum class DiffKindDto { MISSING_ON_PEER, MISSING_ON_SELF, CONTENT_DIFF, META_DIFF, SELECTION_DIFF, IN_SYNC }

@Serializable
data class ConversationDiffDto(
    val conversationId: String,
    val title: String,
    val kind: DiffKindDto,
    val updateAt: Long,
    val nodeCount: Int,
    val totalBytes: Long,
    /** 对端为旧版指纹格式：需走分块内容合并升级，而非跨算法段落指纹比对 */
    val legacyFormat: Boolean = false,
)

/** 段落级摘要：只比指纹，不传正文 */
@Serializable
data class NodeSummaryDto(
    val id: String,
    val fingerprint: String,
    val messageCount: Int,
    val latestAt: Long,
    val selectIndex: Int,
    val selectionFingerprint: String = "",
)

/** 片段级摘要：只比指纹，不传正文 */
@Serializable
data class MessageSummaryDto(
    val id: String,
    val fingerprint: String,
    val createdAt: Long,
    val role: String,
    val size: Int,
)

@Serializable
data class NodeSummariesResponse(val summaries: List<NodeSummaryDto>)

@Serializable
data class MessageSummariesResponse(val summaries: List<MessageSummaryDto>)

/**
 * 单对话「主动刷新」的退避比对载荷：一端把当前对话的消息指纹序列交给另一端，
 * 两端各自排除尾部活动区后，用二分定位第一处分歧，只补发差异消息。
 */
@Serializable
data class ConversationProbe(
    val conversationId: String,
    val messages: List<ProbeMessage>,
)

@Serializable
data class ProbeMessage(
    val id: String,
    val fingerprint: String,
    val createdAt: Long,
    val role: String,
    val nodeId: String,
    /** 助手消息是否已生成完成；false 表示正在流式生成，属尾部活动区 */
    val finished: Boolean = true,
)

@Serializable
data class ProbeResult(
    val ok: Boolean = true,
    val pullIds: List<String> = emptyList(),
    val pushIds: List<String> = emptyList(),
    val commonPrefix: Int = 0,
)

/** 只传一个段落，避免整份对话在链路里复制多份 */
@Serializable
data class NodePayloadDto(val meta: ConversationMetaDto, val node: NodeDto)

/** 只传一条消息，用于锚点/流式片段级补全 */
@Serializable
data class MessagePayloadDto(
    val meta: ConversationMetaDto,
    val nodeId: String,
    val messageJson: String,
    val selectIndex: Int = 0,
    val selectAt: Long = 0L,
    val selectDevice: String = "",
)

@Serializable
data class MergeAck(val ok: Boolean, val fingerprint: String, val merged: Boolean, val message: String = "")

/**
 * 对话合并服务：摘要、差异、分块传输、幂等合并、流式增量落库。
 * Web API 与 SyncClient 共用。
 */
class SyncMergeService(
    private val conversationDAO: ConversationDAO,
    private val conversationRepo: ConversationRepository,
    private val settingsStore: SettingsStore,
    private val status: SyncStatus,
    private val imageResolver: ToolImageSync.ImageUrlResolver = ToolImageSync.ImageUrlResolver { null },
    private val localMigrationStore: LocalMigrationStore = InMemoryLocalMigrationStore(),
) {
    /** SCU-Sync 语义指纹使用的媒体解析器（复用同一 LRU 缓存，避免重复压缩解码） */
    private val mediaResolver: MediaTokenResolver = MediaTokenResolver.fromImageResolver(imageResolver)
    private val migrationMutex = kotlinx.coroutines.sync.Mutex()

    private fun selfName(): String {
        val cfg = settingsStore.settingsFlow.value.syncConfig
        return cfg.deviceName.ifBlank { android.os.Build.MODEL }
    }

    /**
     * 本地无损规范化迁移：
     * - 上次已「完整」完成（!running && completedVersion == 当前版本 && completedAt > 0）则只读标记直接返回；
     * - 崩溃中断或存在失败条目视为未完成，下次启动继续补迁；因 normalizeConversation 幂等，
     *   已迁好的会话 changed=false 不会重复写库，只补未完成部分。
     */
    suspend fun ensureLocalMigrated() {
        migrationMutex.withLock {
            val existing = localMigrationStore.readLocalMigration()
            if (!SyncMigrationPolicy.shouldRunLocalMigration(existing)) {
                // 每次启动都做完成凭证校验（版本一致、非运行中、完成时间有效），不写数据
                Log.d(TAG, "SCU local migration already complete at ${existing?.completedAt}")
                return
            }
            val now = System.currentTimeMillis()
            localMigrationStore.writeLocalMigration(
                MigrationRecord(
                    attemptVersion = SyncMigrationPolicy.TARGET_VERSION,
                    completedVersion = existing?.completedVersion.orEmpty().takeIf {
                        it == SyncMigrationPolicy.TARGET_VERSION
                    }.orEmpty(),
                    running = true,
                    attemptAt = now,
                    completedAt = 0L,
                    normalizedCount = existing?.normalizedCount ?: 0,
                    lastError = "",
                )
            )
            var normalizedCount = 0
            var failedCount = 0
            var lastError = ""
            runCatching {
                conversationDAO.getAllIds().forEach { idStr ->
                    runCatching {
                        val conv = conversationRepo.getConversationById(Uuid.parse(idStr)) ?: return@runCatching
                        val (normalized, changed) = SyncMigrationPolicy.normalizeConversation(conv)
                        if (changed) {
                            conversationRepo.updateConversation(normalized)
                            normalizedCount++
                        }
                    }.onFailure { e ->
                        failedCount++
                        lastError = e.message ?: e.javaClass.simpleName
                    }
                }
            }.onFailure { e ->
                failedCount++
                lastError = e.message ?: e.javaClass.simpleName
            }
            val finishedAt = System.currentTimeMillis()
            val allOk = failedCount == 0
            localMigrationStore.writeLocalMigration(
                MigrationRecord(
                    attemptVersion = SyncMigrationPolicy.TARGET_VERSION,
                    completedVersion = if (allOk) SyncMigrationPolicy.TARGET_VERSION else "",
                    running = false,
                    attemptAt = now,
                    completedAt = finishedAt,
                    normalizedCount = (existing?.normalizedCount ?: 0) + normalizedCount,
                    lastError = lastError,
                )
            )
            Log.i(TAG, "SCU local migration pass done: normalized=$normalizedCount failed=$failedCount error=$lastError")
        }
    }

    /** 本机全部对话摘要（体积极小） */
    suspend fun localSummaries(): List<ConversationSummaryDto> = runCatching {
        ensureLocalMigrated()
        conversationDAO.getAllIds().mapNotNull { id ->
            runCatching {
                val conv = conversationRepo.getConversationById(Uuid.parse(id)) ?: return@mapNotNull null
                ConversationSummaryDto(
                    id = conv.id.toString(),
                    title = conv.title,
                    updateAt = conv.updateAt.toEpochMilli(),
                    createAt = conv.createAt.toEpochMilli(),
                    fingerprint = SemanticCanonical.stableConversationHash(conv, mediaResolver),
                    nodeCount = conv.messageNodes.size,
                    totalBytes = conv.messageNodes.sumOf { node ->
                        node.messages.sumOf { JsonInstant.encodeToString(it).length }.toLong()
                    },
                    metaFingerprint = SemanticCanonical.metadataHash(conv),
                    contentFingerprint = SemanticCanonical.stableContentHash(conv, mediaResolver),
                    selectionFingerprint = SemanticCanonical.stableSelectionHash(conv),
                    canonVersion = SemanticCanonical.CANON_VERSION,
                )
            }.onFailure { Log.w(TAG, "summary failed for $id", it) }.getOrNull()
        }
    }.onFailure { Log.e(TAG, "localSummaries failed", it) }.getOrDefault(emptyList())

    /**
     * 对端把它的摘要发来，本机算出差异。视角：以本机为 SELF。
     * - 同版本（scu-v2）：按 SCU 三段指纹精确分类；
     * - 旧版本对端（canonVersion 为空或不匹配）：不按跨算法指纹判不等，而是走 legacyFormat 分块内容
     *   升级合并；用 (对端旧指纹, 本端旧式指纹) 基线记录避免每次对账重复搬运。
     */
    suspend fun diffWithRemote(remote: List<ConversationSummaryDto>): List<ConversationDiffDto> {
        val local = localSummaries().associateBy { it.id }
        val remoteMap = remote.associateBy { it.id }
        val diffs = mutableListOf<ConversationDiffDto>()
        val localLegacyFps = mutableMapOf<String, String>()

        suspend fun localLegacyFp(id: String): String = localLegacyFps.getOrPut(id) {
            runCatching {
                conversationRepo.getConversationById(Uuid.parse(id))?.let { ConversationMergeEngine.fingerprint(it) }.orEmpty()
            }.getOrDefault("")
        }

        remoteMap.forEach { (id, r) ->
            if (r.canonVersion != SemanticCanonical.CANON_VERSION) {
                val l = local[id]
                when {
                    l == null -> diffs += r.toDiff(DiffKindDto.MISSING_ON_SELF, legacyFormat = true)
                    else -> {
                        val curLocalFp = localLegacyFp(id)
                        val baseline = localMigrationStore.getLegacySyncPair(id)
                        val unchanged = baseline != null &&
                            baseline.remoteLegacyFp == r.fingerprint &&
                            baseline.localLegacyFp == curLocalFp
                        diffs += if (unchanged) {
                            r.toDiff(DiffKindDto.IN_SYNC, legacyFormat = true)
                        } else {
                            // 旧端有变化或首次升级：按整份内容合并升级（纯并集幂等，不覆盖正文）
                            r.toDiff(DiffKindDto.CONTENT_DIFF, legacyFormat = true)
                        }
                    }
                }
            } else {
                diffs += r.toDiff(classifySummaryPair(local[id], r))
            }
        }
        // 本机独有
        local.forEach { (id, l) ->
            if (id !in remoteMap) {
                // 缺失推送本身不比对指纹，新旧端通用
                diffs += l.toDiff(DiffKindDto.MISSING_ON_PEER)
            }
        }
        return diffs
    }

    /** 旧端升级分块合并完成后，记录基线指纹，下一轮若双方均无变动则判 IN_SYNC */
    suspend fun recordLegacySyncBaseline(conversationId: String, remoteLegacyFp: String) {
        runCatching {
            val localLegacyFp = conversationRepo.getConversationById(Uuid.parse(conversationId))
                ?.let { ConversationMergeEngine.fingerprint(it) }.orEmpty()
            localMigrationStore.putLegacySyncPair(
                conversationId,
                LegacySyncPair(remoteLegacyFp = remoteLegacyFp, localLegacyFp = localLegacyFp),
            )
        }
    }

    /** 本机摘要与对端摘要比对（本机视角），供 SyncClient 决定拉取/推送 */
    suspend fun classify(remote: List<ConversationSummaryDto>): SyncClassification {
        val diffs = diffWithRemote(remote)
        val local = localSummaries().associateBy { it.id }
        val remoteMap = remote.associateBy { it.id }
        return SyncClassification(
            pullIds = diffs.filter {
                it.kind == DiffKindDto.MISSING_ON_SELF ||
                    it.kind == DiffKindDto.CONTENT_DIFF ||
                    it.kind == DiffKindDto.META_DIFF ||
                    it.kind == DiffKindDto.SELECTION_DIFF
            }.map { it.conversationId },
            pushIds = diffs.filter {
                it.kind == DiffKindDto.MISSING_ON_PEER || it.kind == DiffKindDto.CONTENT_DIFF
            }.map { it.conversationId },
            fingerprintOf = local.mapValues { it.value.fingerprint } + remoteMap.mapValues { it.value.fingerprint },
        )
    }

    data class SyncClassification(
        val pullIds: List<String>,
        val pushIds: List<String>,
        val fingerprintOf: Map<String, String>,
    )

    /** 取本机某对话的一个分块（按 node 分批，默认每批 50 节点） */
    suspend fun chunkOf(id: String, chunkIndex: Int, chunkSize: Int = 50): ConversationChunkDto? = runCatching {
        val conv = conversationRepo.getConversationById(Uuid.parse(id)) ?: return@runCatching null
        val meta = conv.toMeta(selfName())
        val nodeChunks = conv.tailFirstNodes().chunked(chunkSize)
        if (nodeChunks.isEmpty()) {
            ConversationChunkDto(meta, emptyList(), 0, 1)
        } else {
            val idx = chunkIndex.coerceIn(0, nodeChunks.lastIndex)
            ConversationChunkDto(
                meta = meta,
                nodes = nodeChunks[idx].map { it.toDto(imageResolver) },
                chunkIndex = idx,
                chunkCount = nodeChunks.size,
            )
        }
    }.onFailure { Log.w(TAG, "chunkOf failed for $id", it) }.getOrNull()

    /** 单条对话要传几个分块（客户端先问这个再逐块拉） */
    suspend fun chunkCountOf(id: String, chunkSize: Int = 50): Int = runCatching {
        val conv = conversationRepo.getConversationById(Uuid.parse(id)) ?: return@runCatching 0
        maxOf(1, (conv.messageNodes.size + chunkSize - 1) / chunkSize)
    }.getOrDefault(0)

    /** 段落级摘要：供客户端判断哪些 node 真正不同，一致就停 */
    suspend fun nodeSummaries(id: String): NodeSummariesResponse = runCatching {
        val conv = conversationRepo.getConversationById(Uuid.parse(id))
        NodeSummariesResponse(
            conv?.tailFirstNodes()?.map { node ->
                NodeSummaryDto(
                    id = node.id.toString(),
                    fingerprint = SemanticCanonical.nodeStableContentHash(node, mediaResolver) ?: ACTIVE_ONLY_NODE_FP,
                    messageCount = node.messages.size,
                    latestAt = node.latestAt(),
                    selectIndex = node.selectIndex,
                    selectionFingerprint = SemanticCanonical.nodeStableSelectionHash(node).orEmpty(),
                )
            }.orEmpty()
        )
    }.onFailure { Log.w(TAG, "nodeSummaries failed for $id", it) }
        .getOrDefault(NodeSummariesResponse(emptyList()))

    /** 片段级摘要：只在段落不同时才调用，避免首轮拉全量正文 */
    suspend fun messageSummaries(id: String, nodeId: String): MessageSummariesResponse = runCatching {
        val conv = conversationRepo.getConversationById(Uuid.parse(id))
        val node = conv?.messageNodes?.firstOrNull { it.id.toString() == nodeId }
        MessageSummariesResponse(
            node?.messages?.sortedByDescending { it.createdAt.toEpochMilli() }?.map { msg ->
                MessageSummaryDto(
                    id = msg.id.toString(),
                    fingerprint = SemanticCanonical.messageHash(msg, mediaResolver),
                    createdAt = msg.createdAt.toEpochMilli(),
                    role = msg.role.name,
                    size = JsonInstant.encodeToString(msg.parts).length,
                )
            }.orEmpty()
        )
    }.onFailure { Log.w(TAG, "messageSummaries failed for $id/$nodeId", it) }
        .getOrDefault(MessageSummariesResponse(emptyList()))

    /**
     * 生成单对话的稳定消息指纹序列（主动刷新用）。
     * 采用 SCU-Sync 稳定区规则：只排除「尚未完成的流式助手消息」，
     * 最后一条已定稿用户消息绝不排除，避免掩盖用户正文差异；
     * 指纹使用 SemanticCanonical.messageHash，与全局摘要/下钻判定完全同源。
     */
    suspend fun conversationProbe(id: String): ConversationProbe = runCatching {
        val conv = conversationRepo.getConversationById(Uuid.parse(id))
        ConversationProbe(id, stableProbeMessages(conv, mediaResolver))
    }.onFailure { Log.w(TAG, "conversationProbe failed for $id", it) }
        .getOrDefault(ConversationProbe(id, emptyList()))

    /**
     * 接收对端的 probe，与本端 probe 做退避式比对，返回需要拉取/推送的消息 id。
     * 视角：本端为 SELF。pullIds = 对端有而本端缺/不同；pushIds = 本端有而对端缺/不同。
     */
    suspend fun compareProbe(remote: ConversationProbe): ProbeResult = runCatching {
        val local = conversationProbe(remote.conversationId)
        val localFp = local.messages.map { MsgFp(it.id, it.fingerprint) }
        val remoteFp = remote.messages.map { MsgFp(it.id, it.fingerprint) }
        val d = ConversationDivergence.firstDivergence(localFp, remoteFp)
        ProbeResult(
            ok = true,
            pullIds = d.pullIds,
            pushIds = d.pushIds,
            commonPrefix = d.commonPrefix,
        )
    }.onFailure { Log.w(TAG, "compareProbe failed", it) }
        .getOrDefault(ProbeResult(ok = false))

    /** 只取会话元数据，用于修复“仅标题/配置不同”的轻量对账 */
    suspend fun metaPayload(id: String): ConversationMetaDto? = runCatching {
        val conv = conversationRepo.getConversationById(Uuid.parse(id)) ?: return@runCatching null
        conv.toMeta(selfName())
    }.getOrNull()

    /** 应用对端元数据：走合并引擎的 LWW 裁决，只更新真正更新的字段 */
    suspend fun applyMetaPayload(meta: ConversationMetaDto, senderName: String): MergeAck = runCatching {
        val remote = meta.copy(deviceName = senderName).toConversation(emptyList())
        val local = conversationRepo.getConversationById(Uuid.parse(meta.id))
        val merged = if (local == null) {
            conversationRepo.insertConversation(remote)
            remote
        } else {
            val result = ConversationMergeEngine.merge(local, remote, selfName(), senderName)
            if (result.changed) conversationRepo.updateConversation(result.conversation)
            result.conversation
        }
        MergeAck(true, SemanticCanonical.conversationHash(merged, mediaResolver), true, "meta-merged")
    }.onFailure { Log.w(TAG, "applyMetaPayload failed", it) }
        .getOrDefault(MergeAck(false, "", false, "meta merge failed"))

    /** 只取一个段落的完整内容；调用方已确认该段落不一致 */
    suspend fun nodePayload(id: String, nodeId: String): NodePayloadDto? = runCatching {
        val conv = conversationRepo.getConversationById(Uuid.parse(id)) ?: return@runCatching null
        val node = conv.tailFirstNodes().firstOrNull { it.id.toString() == nodeId } ?: return@runCatching null
        NodePayloadDto(conv.toMeta(selfName()), node.toDto(imageResolver))
    }.onFailure { Log.w(TAG, "nodePayload failed for $id/$nodeId", it) }.getOrNull()

    /** 只取一条消息；用于锚点用户消息与流式片段补全 */
    suspend fun messagePayload(id: String, nodeId: String, messageId: String): MessagePayloadDto? = runCatching {
        val conv = conversationRepo.getConversationById(Uuid.parse(id)) ?: return@runCatching null
        val node = conv.messageNodes.firstOrNull { it.id.toString() == nodeId } ?: return@runCatching null
        val msg = node.messages.firstOrNull { it.id.toString() == messageId } ?: return@runCatching null
        // 序列化前把工具/MCP 输出里的本地 file:// / content:// 图片转成 data: URI，
        // 对端收到后可直接显示；指纹已归一化，不会引发 CONTENT_DIFF 反复拉取。
        val portableMsg = msg.copy(parts = ToolImageSync.externalizeParts(msg.parts, imageResolver))
        MessagePayloadDto(
            meta = conv.toMeta(selfName()),
            nodeId = nodeId,
            messageJson = JsonInstant.encodeToString(portableMsg),
            selectIndex = node.selectIndex,
            selectAt = node.selectAt,
            selectDevice = node.selectDevice,
        )
    }.onFailure { Log.w(TAG, "messagePayload failed for $id/$nodeId/$messageId", it) }.getOrNull()

    /** 合并单个段落：ConversationMergeEngine 按 node id 并集，本地其他段落不会被覆盖 */
    suspend fun applyNodePayload(payload: NodePayloadDto, senderName: String): MergeAck = runCatching {
        val remote = payload.meta.copy(deviceName = senderName).toConversation(listOf(payload.node))
        val local = conversationRepo.getConversationById(Uuid.parse(payload.meta.id))
        val merged = if (local == null) {
            conversationRepo.insertConversation(remote)
            remote
        } else {
            val result = ConversationMergeEngine.merge(local, remote, selfName(), senderName)
            if (result.changed) conversationRepo.updateConversation(result.conversation)
            result.conversation
        }
        status.update { s -> s.copy(stats = s.stats.copy(chunksTransferred = s.stats.chunksTransferred + 1)) }
        MergeAck(true, SemanticCanonical.conversationHash(merged, mediaResolver), true, "node-merged")
    }.onFailure { Log.w(TAG, "applyNodePayload failed", it) }
        .getOrDefault(MergeAck(false, "", false, "node merge failed"))

    /** 合并单条消息：先并入本地同 node 的消息集合，再走幂等合并引擎 */
    suspend fun applyMessagePayload(payload: MessagePayloadDto, senderName: String): MergeAck = runCatching {
        val local = conversationRepo.getConversationById(Uuid.parse(payload.meta.id))
        val existingNode = local?.messageNodes?.firstOrNull { it.id.toString() == payload.nodeId }
        val msg = JsonInstant.decodeFromString<UIMessage>(payload.messageJson)
        val messages = existingNode?.messages?.toMutableList() ?: mutableListOf()
        val idx = messages.indexOfFirst { it.id == msg.id }
        if (idx >= 0) {
            // 对账拉取会带 A 端原始 content:// 图片 url；B 端已存的 data URI 更可移植。
            // 正文/图片取并集择优：正文先到图片后到能补图，data URI 不被 content:// 覆盖。
            val merged = ConversationMergeEngine.mergeUserMessageParts(messages[idx], msg)
            // 工具/MCP 嵌套图片择优（对端 data URI 不被本端 file:// 覆盖）
            messages[idx] = ToolImageSync.mergeNestedToolImages(merged, msg)
        } else messages.add(msg)
        val remoteNode = MessageNode(
            id = Uuid.parse(payload.nodeId),
            selectIndex = payload.selectIndex,
            messages = messages,
            selectAt = payload.selectAt,
            selectDevice = payload.selectDevice.ifBlank { senderName },
        )
        val remoteNodeDto = NodeDto(
            id = remoteNode.id.toString(),
            selectIndex = remoteNode.selectIndex,
            messagesJson = JsonInstant.encodeToString(remoteNode.messages),
            selectAt = remoteNode.selectAt,
            selectDevice = remoteNode.selectDevice,
        )
        val remote = payload.meta.copy(deviceName = senderName).toConversation(listOf(remoteNodeDto))
        val merged = if (local == null) {
            conversationRepo.insertConversation(remote)
            remote
        } else {
            val result = ConversationMergeEngine.merge(local, remote, selfName(), senderName)
            if (result.changed) conversationRepo.updateConversation(result.conversation)
            result.conversation
        }
        status.update { s -> s.copy(stats = s.stats.copy(chunksTransferred = s.stats.chunksTransferred + 1)) }
        MergeAck(true, SemanticCanonical.conversationHash(merged, mediaResolver), true, "message-merged")
    }.onFailure { Log.w(TAG, "applyMessagePayload failed", it) }
        .getOrDefault(MergeAck(false, "", false, "message merge failed"))

    private data class PendingKey(val conversationId: String, val fingerprint: String)
    private class Pending(val chunkCount: Int, val meta: ConversationMetaDto) {
        val chunks = mutableMapOf<Int, List<NodeDto>>()
        @Volatile var createdAt: Long = System.currentTimeMillis()
    }
    private val pending = ConcurrentHashMap<PendingKey, Pending>()

    /**
     * 接收一个分块；全部到齐后执行合并落库（§5.2 阶段三/四）。
     * 用 (conversationId, fingerprint) 作为一次传输的 key，避免半截数据被误判为已同步。
     */
    suspend fun acceptChunk(chunk: ConversationChunkDto, senderName: String): MergeAck {
        return try {
            purgeStalePending()
            val key = PendingKey(chunk.meta.id, chunk.meta.fingerprint)
            val p = pending.getOrPut(key) { Pending(chunk.chunkCount, chunk.meta.copy(deviceName = senderName)) }
            p.chunks[chunk.chunkIndex] = chunk.nodes
            p.createdAt = System.currentTimeMillis()

            if (p.chunks.size < p.chunkCount) {
                MergeAck(true, chunk.meta.fingerprint, false, "chunk ${p.chunks.size}/${p.chunkCount}")
            } else {
                val allNodes = (0 until p.chunkCount).flatMap { p.chunks[it].orEmpty() }
                val remote = p.meta.copy(deviceName = senderName).toConversation(allNodes)
                pending.remove(key)

                val local = conversationRepo.getConversationById(Uuid.parse(remote.id.toString()))
                val merged = if (local == null) {
                    conversationRepo.insertConversation(remote)
                    remote
                } else {
                    val mergeResult = ConversationMergeEngine.merge(
                        local = local, remote = remote,
                        localDeviceName = selfName(), remoteDeviceName = senderName,
                    )
                    if (mergeResult.changed) conversationRepo.updateConversation(mergeResult.conversation)
                    mergeResult.conversation
                }

                status.update { s ->
                    s.copy(stats = s.stats.copy(
                        conversationsMerged = s.stats.conversationsMerged + 1,
                        chunksTransferred = s.stats.chunksTransferred + p.chunkCount,
                        lastSyncAt = System.currentTimeMillis(),
                    ))
                }
                MergeAck(true, SemanticCanonical.conversationHash(merged, mediaResolver), true, "merged")
            }
        } catch (e: Exception) {
            Log.e(TAG, "acceptChunk failed", e)
            MergeAck(false, "", false, e.message.orEmpty())
        }
    }

    /**
     * 流式增量：把对端 message_delta 应用到本地正在进行的会话（§5.1）。
     * 用 nodeId+messageId 定位；同 id 消息原地替换文本，否则作为新分支加入并选中。
     * 这里只改内存中的会话状态由上层通知；直接落库交给 finish 时的对账，避免与本地生成写冲突。
     */
    suspend fun applyStreamDelta(sessionId: String, messageId: String, delta: String): Boolean = runCatching {
        val conv = conversationRepo.getConversationById(Uuid.parse(sessionId)) ?: return@runCatching false
        val msgId = Uuid.parse(messageId)
        // 找到含该 messageId 的节点，追加文本；找不到则跳过（会话可能尚未落库）
        val updatedNodes = conv.messageNodes.map { node ->
            val idx = node.messages.indexOfFirst { it.id == msgId }
            if (idx < 0) return@map node
            val old = node.messages[idx]
            // SyncMirror 推送的是完整文本快照（toText()），替换第一个 Text part 内容；
            // 没有 Text part 才追加，避免流式过程中文本无限累积。
            val newParts = if (old.parts.any { it is me.rerere.ai.ui.UIMessagePart.Text }) {
                old.parts.map { part ->
                    if (part is me.rerere.ai.ui.UIMessagePart.Text) part.copy(text = delta) else part
                }
            } else {
                old.parts + listOf(me.rerere.ai.ui.UIMessagePart.Text(delta))
            }
            val newMsg = old.copy(parts = newParts, finishedAt = null)
            node.copy(messages = node.messages.toMutableList().also { it[idx] = newMsg })
        }
        if (updatedNodes != conv.messageNodes) {
            conversationRepo.updateConversation(conv.copy(messageNodes = updatedNodes))
            status.update { s ->
                s.copy(stats = s.stats.copy(streamEventsPushed = s.stats.streamEventsPushed + 1))
            }
            true
        } else false
    }.onFailure { Log.w(TAG, "applyStreamDelta failed", it) }.getOrDefault(false)

    /** 清理超时未完成的暂存分块（防内存泄漏） */
    fun purgeStalePending(maxAgeMs: Long = 10 * 60 * 1000) {
        val now = System.currentTimeMillis()
        pending.entries.removeIf { now - it.value.createdAt > maxAgeMs }
    }

    private fun ConversationSummaryDto.toDiff(kind: DiffKindDto, legacyFormat: Boolean = false) = ConversationDiffDto(
        conversationId = id, title = title, kind = kind, updateAt = updateAt,
        nodeCount = nodeCount, totalBytes = totalBytes, legacyFormat = legacyFormat,
    )

    private fun Conversation.toMeta(device: String) = ConversationMetaDto(
        id = id.toString(),
        assistantId = assistantId.toString(),
        title = title,
        createAt = createAt.toEpochMilli(),
        updateAt = updateAt.toEpochMilli(),
        isPinned = isPinned,
        customSystemPrompt = customSystemPrompt.orEmpty(),
        chatSuggestions = JsonInstant.encodeToString(chatSuggestions),
        modeInjectionIds = JsonInstant.encodeToString(modeInjectionIds),
        lorebookIds = JsonInstant.encodeToString(lorebookIds),
        workspaceCwd = workspaceCwd.orEmpty(),
        folderId = folderId?.toString().orEmpty(),
        config = config?.let { JsonInstant.encodeToString(it) }.orEmpty(),
        deviceName = device,
        fingerprint = SemanticCanonical.conversationHash(this, mediaResolver),
        titleAt = titleAt,
        titleDevice = titleDevice,
    )

    private fun MessageNode.toDto(resolver: ToolImageSync.ImageUrlResolver) = NodeDto(
        id = id.toString(),
        selectIndex = selectIndex,
        messagesJson = JsonInstant.encodeToString(
            messages.map { it.copy(parts = ToolImageSync.externalizeParts(it.parts, resolver)) }
        ),
        selectAt = selectAt,
        selectDevice = selectDevice,
    )

    private fun ConversationMetaDto.toConversation(nodes: List<NodeDto>) = Conversation(
        id = Uuid.parse(id),
        assistantId = Uuid.parse(assistantId),
        title = title,
        createAt = Instant.ofEpochMilli(createAt),
        updateAt = Instant.ofEpochMilli(updateAt),
        isPinned = isPinned,
        customSystemPrompt = customSystemPrompt.ifEmpty { null },
        chatSuggestions = JsonInstant.decodeFromString(chatSuggestions),
        modeInjectionIds = JsonInstant.decodeFromString(modeInjectionIds),
        lorebookIds = JsonInstant.decodeFromString(lorebookIds),
        workspaceCwd = workspaceCwd.ifEmpty { null },
        folderId = folderId.ifEmpty { null }?.let { Uuid.parse(it) },
        config = config.ifEmpty { null }?.let { JsonInstant.decodeFromString(it) },
        titleAt = titleAt,
        titleDevice = titleDevice,
        messageNodes = nodes.map { n ->
            MessageNode(
                id = Uuid.parse(n.id),
                selectIndex = n.selectIndex,
                messages = JsonInstant.decodeFromString<List<UIMessage>>(n.messagesJson),
                selectAt = n.selectAt,
                selectDevice = n.selectDevice.ifBlank { deviceName },
            )
        },
    )
}

/** 对端摘要是否属于旧版算法（需走升级迁移，而非 SCU 指纹直接比对） */
internal fun isLegacySummary(remote: ConversationSummaryDto?): Boolean =
    remote != null && remote.canonVersion != SemanticCanonical.CANON_VERSION

/** 纯活动流式节点的段落指纹占位：稳定子集为空，两端视为一致，不触发下钻 */
internal const val ACTIVE_ONLY_NODE_FP = "active-only"

/**
 * 摘要三段指纹 → 差异分类（SCU-Sync L4/L5 口径，纯函数便于回归测试）。
 * 稳定区只排除未完成流式助手消息；活动区差异在摘要层视为 IN_SYNC，
 * 由实时 EVENT_CHUNK 通道负责流式镜像，避免对账反复拉同一段对话。
 * 对端为旧包（无三段指纹）时仍按 CONTENT_DIFF 走下钻，保证向后兼容。
 */
internal fun classifySummaryPair(
    local: ConversationSummaryDto?,
    remote: ConversationSummaryDto?,
): DiffKindDto = when {
    remote == null -> DiffKindDto.MISSING_ON_PEER
    local == null -> DiffKindDto.MISSING_ON_SELF
    local.fingerprint == remote.fingerprint -> DiffKindDto.IN_SYNC
    remote.metaFingerprint.isEmpty() ||
        remote.contentFingerprint.isEmpty() ||
        remote.selectionFingerprint.isEmpty() -> DiffKindDto.CONTENT_DIFF
    local.contentFingerprint != remote.contentFingerprint -> DiffKindDto.CONTENT_DIFF
    local.metaFingerprint != remote.metaFingerprint -> DiffKindDto.META_DIFF
    local.selectionFingerprint != remote.selectionFingerprint -> DiffKindDto.SELECTION_DIFF
    else -> DiffKindDto.IN_SYNC
}

/** 主动刷新探针的稳定消息序列：与 SCU-Sync 稳定区完全同源，绝不剔除最后一条用户消息 */
internal fun stableProbeMessages(
    conversation: Conversation?,
    mediaResolver: MediaTokenResolver? = null,
): List<ProbeMessage> = conversation?.messageNodes.orEmpty().flatMap { node ->
    node.messages
        .filterNot { it.role == MessageRole.ASSISTANT && it.finishedAt == null }
        .map { msg ->
            ProbeMessage(
                id = msg.id.toString(),
                fingerprint = SemanticCanonical.messageHash(msg, mediaResolver),
                createdAt = msg.createdAt.toEpochMilli(),
                role = msg.role.name,
                nodeId = node.id.toString(),
                finished = msg.finishedAt != null,
            )
        }
}.sortedBy { it.createdAt }

/** 大对话优先传最新尾部；合并引擎会再按消息时间正序排列，所以传输顺序不影响最终顺序 */
private fun Conversation.tailFirstNodes(): List<MessageNode> =
    messageNodes.sortedWith(compareByDescending<MessageNode> { it.latestAt() }.thenBy { it.id.toString() })

private fun MessageNode.latestAt(): Long =
    messages.maxOfOrNull { it.createdAt.toEpochMilli() } ?: 0L

private fun LocalDateTime.toEpochMilli(): Long = toInstant(TimeZone.UTC).toEpochMilliseconds()
