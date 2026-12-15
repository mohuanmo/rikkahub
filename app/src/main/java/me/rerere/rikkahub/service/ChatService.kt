package me.rerere.rikkahub.service

import android.app.Application
import android.graphics.Bitmap
import android.graphics.BitmapFactory
import android.net.Uri
import android.os.Build
import android.util.Base64
import android.util.Log
import androidx.annotation.StringRes
import androidx.core.net.toUri
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.completeWith
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.datetime.TimeZone
import kotlinx.datetime.toInstant
import kotlinx.datetime.toLocalDateTime
import me.rerere.ai.agent.AgentEvent
import me.rerere.ai.agent.AgentFinishReason
import me.rerere.ai.agent.RetryAttempt
import me.rerere.ai.agent.runAgent
import me.rerere.ai.core.MessageRole
import me.rerere.ai.provider.BuiltInTools
import me.rerere.ai.provider.Model
import me.rerere.ai.provider.ModelAbility
import me.rerere.ai.ui.StreamChunk
import me.rerere.ai.ui.StreamChunkHandler
import me.rerere.ai.ui.ToolApprovalState
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessagePart
import me.rerere.ai.ui.isEmptyInputMessage
import me.rerere.common.android.Logging
import me.rerere.rikkahub.AppScope
import me.rerere.rikkahub.R
import me.rerere.rikkahub.data.ai.ChatRequestFactory
import me.rerere.rikkahub.data.ai.ChatTurnContext
import me.rerere.rikkahub.data.ai.ConversationMetaGenerator
import me.rerere.rikkahub.data.ai.MemoryConsolidationScheduler
import me.rerere.rikkahub.data.ai.TranslationHandler
import me.rerere.rikkahub.data.ai.mcp.McpManager
import me.rerere.rikkahub.data.ai.prompts.buildCompressPrompt
import me.rerere.rikkahub.data.ai.tools.InvalidMcpServerNamesException
import me.rerere.rikkahub.data.ai.tools.shouldUseExternalWebSearch
import me.rerere.rikkahub.data.datastore.SettingsStore
import me.rerere.rikkahub.data.datastore.getAssistantById
import me.rerere.rikkahub.data.datastore.getCurrentAssistant
import me.rerere.rikkahub.data.event.AppEvent
import me.rerere.rikkahub.data.event.AppEventBus
import me.rerere.rikkahub.data.files.ChatDraftStore
import me.rerere.rikkahub.data.files.FilesManager
import me.rerere.rikkahub.data.model.Assistant
import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.model.MessageNode
import me.rerere.rikkahub.data.model.bindConfig
import me.rerere.rikkahub.data.model.cancelInterruptedTools
import me.rerere.rikkahub.data.model.deleteMessage
import me.rerere.rikkahub.data.model.editMessage
import me.rerere.rikkahub.data.model.fillModelSnapshots
import me.rerere.rikkahub.data.model.fork
import me.rerere.rikkahub.data.model.getAssistantOf
import me.rerere.rikkahub.data.model.getChatModelOf
import me.rerere.rikkahub.data.model.getStoredAssistantOf
import me.rerere.rikkahub.data.model.insertContextCheckpoint
import me.rerere.rikkahub.data.model.isAwaitingToolApproval
import me.rerere.rikkahub.data.model.lastContextTokens
import me.rerere.rikkahub.data.model.localFileUrls
import me.rerere.rikkahub.data.model.replaceUserRegexes
import me.rerere.rikkahub.data.model.selectBranch
import me.rerere.rikkahub.data.model.toMessageNode
import me.rerere.rikkahub.data.model.withAssistantUpdate
import me.rerere.rikkahub.data.model.withNodeFavorite
import me.rerere.rikkahub.data.model.withToolApproval
import me.rerere.rikkahub.data.model.withTranslation
import me.rerere.rikkahub.data.model.withoutConversationFields
import me.rerere.rikkahub.data.model.withoutUnresumableToolCalls
import me.rerere.rikkahub.data.repository.ConversationRepository
import me.rerere.rikkahub.data.repository.FolderRepository
import me.rerere.rikkahub.data.sync.p2p.ConversationMergeEngine
import me.rerere.rikkahub.data.sync.p2p.SyncMirror
import me.rerere.rikkahub.data.sync.p2p.SyncPayloadCodec
import me.rerere.rikkahub.utils.JsonInstant
import me.rerere.rikkahub.web.BadRequestException
import me.rerere.rikkahub.web.NotFoundException
import java.net.ConnectException
import java.net.NoRouteToHostException
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlin.uuid.Uuid

private const val TAG = "ChatService"

/** 等待上一轮生成的最长时间：超时后取消前任继续，避免挂起的任务把任务槽永久占死。 */
private const val PREVIOUS_JOB_WAIT_TIMEOUT_MS = 30_000L

/** B 端去重与追加 token 的键：同一条助手消息的 thinking / answer 各自独立累计。 */
private data class RemoteStreamKey(val messageId: Uuid, val eventType: String)

/** B 端复用 StreamChunkHandler 时的状态键：同一条消息、同一个 streamId 共用一台状态机。 */
private data class RemoteChunkKey(val messageId: Uuid, val streamId: String)

/**
 * 一条远端响应流的状态：handler 记录 part 下标，base 是当前累积出的助手消息。
 * handler 有状态且非线程安全，必须与 base 配对缓存；换 streamId（重试）时整体丢弃重建。
 */
private class RemoteChunkState(
    val handler: StreamChunkHandler,
    var base: UIMessage,
)

/**
 * A 端把 provider 的原始 StreamChunk 原样序列化，B 端复用同一个 StreamChunkHandler 按序喂入。
 * 这样 B 端得到与 A 端逐字节一致的消息结构：文本、思考、工具、服务端工具全是原生 part，
 * 顺序也天然是「消息→工具调用→消息」，无需任何伪文本重建，全程无感。
 *
 * wire 文本格式：`modelId<LF>chunkJson`。modelId 是 UUID（不含换行），chunkJson 是单行
 * JSON（JsonInstant 未开 prettyPrint），按第一个换行拆分即安全。带上 modelId 是为了让
 * B 端流式的助手消息能显示正确的模型名与头像——否则只有正文、缺「deepseek-flash」标签。
 *
 * StreamChunk 是 @Serializable sealed class（子类带 @SerialName），JsonInstant 已开启
 * classDiscriminator 默认多态，可直接序列化/反序列化。
 */
internal fun StreamChunk.encodeForSync(modelId: String): String =
    modelId + "\n" + JsonInstant.encodeToString(StreamChunk.serializer(), this)

internal data class DecodedSyncChunk(val modelId: String?, val chunk: StreamChunk)

/**
 * 用户消息的图片同步前缀：把图片以 data URI 附在正文前面发给 B 端。
 * B 端解析后构造原生 Image part（data: URI），显示（Coil）和发给模型（encodeBase64）
 * 两条链路都能直接消费，等价于用户在 B 端自己拍的图。
 */
private const val USER_IMAGE_PREFIX = "UIMG:"
private const val USER_IMAGE_SEP = '\u001e' // 多张图片之间分隔（正文用 \n 分隔）

/** 同步图片压缩上限：最长边 1280、质量 80，避免 Base64 正文膨胀过大、占用资源。 */
private const val SYNC_IMAGE_MAX_EDGE = 1280
private const val SYNC_IMAGE_QUALITY = 80

/**
 * A 端把本地图片 uri 读成压缩后的 data URI。GIF/非图片原样跳过压缩，避免破坏动图。
 * 返回 null 表示读取失败（该图片本次不同步，不影响正文）。
 */
private fun Application.localImageToDataUri(uriString: String): String? = runCatching {
    val uri = uriString.toUri()
    if (!uriString.startsWith("content") && !uriString.startsWith("file")) return null
    val mime = contentResolver.getType(uri) ?: "image/jpeg"
    if (mime == "image/gif") {
        // GIF 保持原始字节，避免压缩破坏动画
        val bytes = contentResolver.openInputStream(uri)?.use { it.readBytes() } ?: return null
        return "data:image/gif;base64," + Base64.encodeToString(bytes, Base64.NO_WRAP)
    }
    // 先采样得到尺寸，再按需缩小，控制内存与 wire 体积
    val bounds = BitmapFactory.Options().apply { inJustDecodeBounds = true }
    contentResolver.openInputStream(uri)?.use { BitmapFactory.decodeStream(it, null, bounds) }
    val w = bounds.outWidth
    val h = bounds.outHeight
    if (w <= 0 || h <= 0) return null
    var sample = 1
    while (maxOf(w, h) / sample > SYNC_IMAGE_MAX_EDGE) sample *= 2
    val opts = BitmapFactory.Options().apply { inSampleSize = sample }
    val bitmap = contentResolver.openInputStream(uri)?.use { BitmapFactory.decodeStream(it, null, opts) }
        ?: return null
    val out = java.io.ByteArrayOutputStream()
    bitmap.compress(Bitmap.CompressFormat.JPEG, SYNC_IMAGE_QUALITY, out)
    bitmap.recycle()
    "data:image/jpeg;base64," + Base64.encodeToString(out.toByteArray(), Base64.NO_WRAP)
}.getOrNull()

/**
 * 把用户消息的正文 + 图片列表编码成 EVENT_USER 的 text。
 * 无图片时退化为纯正文（兼容旧包与旧日志）；有图片时加前缀带 data URI 列表。
 */
internal fun encodeUserWire(text: String, imageDataUris: List<String>): String =
    if (imageDataUris.isEmpty()) text
    else USER_IMAGE_PREFIX + imageDataUris.joinToString(USER_IMAGE_SEP.toString()) + "\n" + text

internal data class DecodedUserWire(val text: String, val imageDataUris: List<String>)

internal fun decodeUserWire(text: String): DecodedUserWire {
    if (!text.startsWith(USER_IMAGE_PREFIX)) return DecodedUserWire(text, emptyList())
    val nl = text.indexOf('\n')
    if (nl < 0) return DecodedUserWire(text, emptyList())
    val imgs = text.substring(USER_IMAGE_PREFIX.length, nl)
        .split(USER_IMAGE_SEP)
        .filter { it.startsWith("data:image/") }
    val body = text.substring(nl + 1)
    return DecodedUserWire(body, imgs)
}

internal fun decodeSyncChunk(text: String): DecodedSyncChunk? {
    val sep = text.indexOf('\n')
    // sep==0 表示 modelId 为空（A 端消息没有模型），此时 chunk 仍必须解码，
    // 否则这段模型输出会被整条丢弃。只有连分隔换行都没有才判定为格式错误。
    if (sep < 0) return null
    val modelId = text.substring(0, sep).takeIf { it.isNotBlank() }
    val json = text.substring(sep + 1)
    val chunk = runCatching { JsonInstant.decodeFromString<StreamChunk>(json) }.getOrNull()
        ?: return null
    return DecodedSyncChunk(modelId, chunk)
}

// 一轮回复里连续调用工具可以跑很久，每隔这么久把已经执行完的步骤落一次库
private val TurnCheckpointInterval = 30.seconds

data class ChatError(
    val id: Uuid = Uuid.random(),
    val title: String? = null,
    val error: Throwable,
    val conversationId: Uuid? = null,
    val timestamp: Long = System.currentTimeMillis(),
    val solution: ChatErrorSolution? = null,
)

enum class ChatErrorSolution {
    CheckFastModelSettings,
}

class ChatService(
    private val context: Application,
    private val appScope: AppScope,
    private val appEventBus: AppEventBus,
    private val settingsStore: SettingsStore,
    private val conversationRepo: ConversationRepository,
    private val requestFactory: ChatRequestFactory,
    private val memoryConsolidationScheduler: MemoryConsolidationScheduler,
    private val translationHandler: TranslationHandler,
    private val metaGenerator: ConversationMetaGenerator,
    val mcpManager: McpManager,
    private val filesManager: FilesManager,
    private val folderRepository: FolderRepository,
    private val backgroundShellManager: BackgroundShellManager,
    private val syncMirror: SyncMirror,
    private val draftStore: ChatDraftStore,
) {
    /** 本地设备名，用于标题/分支选择的 LWW 平局裁决 */
    private fun localDeviceName(): String =
        settingsStore.settingsFlow.value.syncConfig.deviceName.ifBlank { Build.MODEL }

    /** 一次 agent 运行发给模型的消息，和回复要写进的节点 */
    private class ReplyTarget(val history: List<UIMessage>, val nodeId: Uuid) {
        /** 接着已有的助手消息写时是它的 id，新开回复时为空 */
        val continuedMessageId: Uuid? get() = history.lastOrNull()?.takeIf { it.role == MessageRole.ASSISTANT }?.id
    }

    private fun replyTargetOf(conversation: Conversation, regenerateNodeId: Uuid?): ReplyTarget {
        val nodes = conversation.messageNodes
        val history = if (regenerateNodeId != null) {
            val index = nodes.indexOfFirst { it.id == regenerateNodeId }
            check(index != -1) { "Message node $regenerateNodeId not found" }
            conversation.currentMessages.take(index)
        } else {
            conversation.currentMessages
        }
        val nodeId = when {
            history.lastOrNull()?.role == MessageRole.ASSISTANT -> nodes[history.lastIndex].id
            regenerateNodeId != null -> regenerateNodeId
            else -> Uuid.random()
        }
        return ReplyTarget(history, nodeId)
    }

    /** 一轮生成的结果 */
    private sealed interface TurnResult {
        data class Finished(val reason: AgentFinishReason) : TurnResult

        /** 没能完成：错误已经报告给用户，消息队列也已暂停 */
        data object Failed : TurnResult
    }

    private val conversationStore = object : ConversationStore {
        override suspend fun prepareWrite(): (Conversation) -> Conversation {
            // 会话落库即视为开始，此时把助手的配置固定到会话上
            val settings = settingsStore.awaitLoaded()
            return { it.bindConfig(settings).fillModelSnapshots(settings) }
        }

        override suspend fun write(previous: Conversation?, current: Conversation) {
            if (previous == null && !conversationRepo.existsConversationById(current.id)) {
                conversationRepo.insertConversation(current)
            } else {
                conversationRepo.updateConversation(current)
            }
            if (previous != null && previous.messageNodes !== current.messageNodes) {
                withContext(Dispatchers.IO) { deleteUnreferencedFiles(previous, current) }
                val currentNodeIds = current.messageNodes.mapTo(HashSet()) { it.id }
                val removedNodeIds = previous.messageNodes.map { it.id }.filterNot { it in currentNodeIds }
                if (removedNodeIds.isNotEmpty()) conversationRepo.deleteNodeFavorites(current.id, removedNodeIds)
            }
        }
    }

    /** 远程流式增量按 seq 幂等；同一 messageId 换 streamId（网络重试）时从新流重新累计。 */
    private val remoteStreamLastSeq = ConcurrentHashMap<RemoteStreamKey, Long>()
    private val remoteStreamActive = ConcurrentHashMap<RemoteStreamKey, String>()

    /**
     * B 端复用 StreamChunkHandler 还原 A 端消息的状态机：key=(messageId, streamId)。
     * 收到原始 chunk 后按序喂给同一台 handler，得到与 A 端一致的消息结构（含真实工具 part）。
     */
    private val remoteChunkStates = ConcurrentHashMap<RemoteChunkKey, RemoteChunkState>()

    private val sessionManager = ConversationSessionManager(
        scope = appScope,
        store = conversationStore,
        createInitialConversation = { id ->
            Conversation.ofId(id, assistantId = settingsStore.settingsFlow.value.getCurrentAssistant().id)
        },
        onGenerationFinished = ::onSessionGenerationFinished,
        onSessionRemoved = memoryConsolidationScheduler::onConversationLeft,
    )

    private val _errors = MutableStateFlow<List<ChatError>>(emptyList())
    val errors: StateFlow<List<ChatError>> = _errors.asStateFlow()

    fun addError(
        error: Throwable,
        conversationId: Uuid? = null,
        title: String? = null,
        solution: ChatErrorSolution? = null,
    ) {
        if (error is CancellationException) return
        _errors.update {
            it + ChatError(title = title, error = error, conversationId = conversationId, solution = solution)
        }
    }

    fun dismissError(id: Uuid) {
        _errors.update { list -> list.filter { it.id != id } }
    }

    fun clearAllErrors() {
        _errors.value = emptyList()
    }

    private val _generationDoneFlow = MutableSharedFlow<Uuid>()
    val generationDoneFlow: SharedFlow<Uuid> = _generationDoneFlow.asSharedFlow()

    // 会话被删除后发出，还开着这个会话的页面据此清空输入框（草稿和附件已经删掉了）
    private val _conversationDeletedFlow = MutableSharedFlow<Uuid>(extraBufferCapacity = 16)
    val conversationDeletedFlow: SharedFlow<Uuid> = _conversationDeletedFlow.asSharedFlow()

    fun cleanup() = runCatching { sessionManager.cleanup() }

    init {
        appScope.launch {
            backgroundShellManager.noticeEvents.collect { event ->
                when (event) {
                    is BackgroundShellNoticeEvent.Posted -> postNotice(event.conversationId, event.key, event.notice)
                    is BackgroundShellNoticeEvent.Withdrawn ->
                        sessionManager.get(event.conversationId)?.inbox?.withdraw(event.key)
                }
            }
        }
    }

    private fun onSessionGenerationFinished(session: ConversationSession, cause: Throwable?) {
        // 取消只来自停止（已自行暂停）或删除，这里再暂停会盖掉停止后用户发送时恢复的队列
        if (cause != null && cause !is CancellationException) session.inbox.pause()
        if (session.state.value.isAwaitingToolApproval) {
            session.inbox.failReplyWaiters(context.getString(R.string.chat_page_voice_tool_approval))
        }
        appScope.launch {
            // 先压缩再处理收件箱：压缩任务结束时会再回到这里
            if (cause == null && launchAutoCompressIfNeeded(session) != null) return@launch
            dispatchInbox(session.id)
        }
    }

    // 保留 UI/Web 的入口，生命周期和状态查询统一交给 SessionManager。
    fun addConversationReference(conversationId: Uuid) {
        sessionManager.acquire(conversationId)
    }

    fun removeConversationReference(conversationId: Uuid) {
        sessionManager.release(conversationId)
    }

    fun getConversationFlow(conversationId: Uuid): StateFlow<Conversation> =
        sessionManager.getConversationFlow(conversationId)

    /** 会话的最新内容：已加载的以内存为准，否则读数据库 */
    suspend fun getConversation(conversationId: Uuid): Conversation? =
        sessionManager.get(conversationId)?.takeIf { it.isInitialized }?.state?.value
            ?: conversationRepo.getConversationById(conversationId)

    /**
     * 双设备同步：把对端流式的助手消息文本快照应用到本地会话。
     *
     * - 同一助手同一对话但新消息 id 还没落库时，用 v2 payload 里的 nodeId/createdAt
     *   先建一条临时助手消息，UI 立刻能看到流式文本；生成结束后的原文合并会覆盖它。
     * - 会话已在内存中：走 [ConversationSession.tryUpdate] 改内存并 flush，遵守内存权威。
     * - 会话未加载：直接改数据库，下次打开就是最新内容。
     */
    suspend fun applyRemoteMessageText(
        conversationId: Uuid,
        messageId: Uuid,
        text: String,
        nodeId: Uuid? = null,
        createdAt: String? = null,
    ): Boolean = runCatching {
        val session = sessionManager.get(conversationId)
        if (session != null && session.isInitialized) {
            val changed = session.tryUpdate { conv ->
                upsertRemoteMessage(conv, messageId, text, nodeId, createdAt)
            }
            if (changed != null) {
                session.flush()
                true
            } else false
        } else {
            val conv = conversationRepo.getConversationById(conversationId) ?: return@runCatching false
            val updated = upsertRemoteMessage(conv, messageId, text, nodeId, createdAt)
                ?: return@runCatching false
            conversationRepo.updateConversation(updated)
            true
        }
    }.onFailure { Log.w(TAG, "applyRemoteMessageText failed", it) }.getOrDefault(false)

    /**
     * 返回 null 表示无法定位（老 payload 且 B 端还没有这条消息）。
     * 已完成消息不再被流式快照回退，避免迟到的 delta 覆盖原文。
     */
    private fun upsertRemoteMessage(
        conv: Conversation,
        messageId: Uuid,
        text: String,
        nodeId: Uuid?,
        createdAt: String?,
    ): Conversation? {
        val nodeIndex = conv.messageNodes.indexOfFirst { node -> node.messages.any { it.id == messageId } }
        if (nodeIndex >= 0) {
            val node = conv.messageNodes[nodeIndex]
            val mi = node.messages.indexOfFirst { it.id == messageId }
            val old = node.messages[mi]
            if (old.finishedAt != null) return conv
            val parts = old.parts.map { part ->
                if (part is UIMessagePart.Text) part.copy(text = text) else part
            }.let { result ->
                if (result.any { it is UIMessagePart.Text }) result
                else result + UIMessagePart.Text(text)
            }
            val updated = old.copy(parts = parts, finishedAt = null)
            val nodes = conv.messageNodes.toMutableList().also { nodes ->
                nodes[nodeIndex] = node.copy(messages = node.messages.toMutableList().also { msgs ->
                    msgs[mi] = updated
                })
            }
            return conv.copy(
                messageNodes = ConversationMergeEngine.sortedNodes(nodes),
                updateAt = java.time.Instant.now(),
            )
        }

        if (nodeId == null) return null
        val provisional = UIMessage(
            id = messageId,
            role = MessageRole.ASSISTANT,
            parts = listOf(UIMessagePart.Text(text)),
            createdAt = parseRemoteCreatedAt(createdAt),
            finishedAt = null,
        )
        val nodes = conv.messageNodes.toMutableList()
        val existing = nodes.indexOfFirst { it.id == nodeId }
        if (existing >= 0) {
            val node = nodes[existing]
            nodes[existing] = node.copy(messages = node.messages + provisional)
        } else {
            nodes += MessageNode(id = nodeId, messages = listOf(provisional), selectIndex = 0)
        }
        return conv.copy(
            messageNodes = ConversationMergeEngine.sortedNodes(nodes),
            updateAt = java.time.Instant.now(),
        )
    }

    private fun parseRemoteCreatedAt(value: String?): kotlinx.datetime.LocalDateTime {
        if (!value.isNullOrBlank()) {
            runCatching { kotlinx.datetime.LocalDateTime.parse(value) }.getOrNull()?.let { return it }
        }
        return kotlinx.datetime.Instant.fromEpochMilliseconds(System.currentTimeMillis())
            .toLocalDateTime(kotlinx.datetime.TimeZone.currentSystemDefault())
    }

    /**
     * 对端用户问题：按 A 端 sendQueuedMessage 的正常路径落成一个 USER MessageNode，
     * 而不是往助手消息上硬贴文本。这样 B 端看起来和自己在聊天页发消息一样。
     */
    suspend fun applyRemoteUserMessage(
        conversationId: Uuid,
        messageId: Uuid,
        nodeId: Uuid?,
        createdAt: String,
        text: String,
        assistantId: Uuid? = null,
    ): Boolean = runCatching {
        if (text.isEmpty()) return@runCatching true
        // 解析 A 端带来的图片：还原成原生 Image part（data URI）。显示与发模型都走原生链路，
        // B 端接着追问时模型也能看到这张图，等价于用户在 B 自己拍的图。
        val wire = decodeUserWire(text)
        val parts = buildList {
            if (wire.text.isNotBlank()) add(UIMessagePart.Text(wire.text))
            wire.imageDataUris.forEach { add(UIMessagePart.Image(it)) }
        }
        if (parts.isEmpty()) return@runCatching true
        mutateRemoteConversation(conversationId, assistantId) { conv ->
            upsertRemoteUserMessage(conv, messageId, nodeId, createdAt, parts)
        }
    }.onFailure { Log.w(TAG, "applyRemoteUserMessage failed", it) }.getOrDefault(false)

    /** 对端标题控制事件：按 (ts,deviceId) LWW 收敛，避免两端同时生成标题互相覆盖。 */
    suspend fun applyRemoteTitle(
        conversationId: Uuid,
        title: String,
        remoteDevice: String = "",
    ): Boolean = runCatching {
        val stamped = SyncPayloadCodec.decodeStampText(title)
        val incomingTitle = stamped?.text ?: title
        val incomingAt = stamped?.ts ?: 0L
        val incomingDevice = stamped?.device?.ifBlank { remoteDevice }.orEmpty()
        if (incomingTitle.isEmpty()) return@runCatching true
        mutateRemoteConversation(conversationId, null) { conv ->
            val newer = incomingAt > conv.titleAt ||
                (incomingAt == conv.titleAt && conv.titleAt == 0L) ||
                (incomingAt == conv.titleAt && incomingDevice < conv.titleDevice.ifBlank { localDeviceName() })
            if (!newer && conv.title == incomingTitle) null
            else if (!newer) null
            else conv.copy(title = incomingTitle, titleAt = incomingAt, titleDevice = incomingDevice)
        }
    }.onFailure { Log.w(TAG, "applyRemoteTitle failed", it) }.getOrDefault(false)

    /** 对端分支选择控制事件：新分支/手动切换都按 (ts,deviceId) LWW 收敛。 */
    suspend fun applyRemoteBranch(
        conversationId: Uuid,
        nodeId: Uuid,
        selectIndex: Int,
        ts: Long,
        device: String,
    ): Boolean = runCatching {
        mutateRemoteConversation(conversationId, null) { conv ->
            val node = conv.messageNodes.firstOrNull { it.id == nodeId } ?: return@mutateRemoteConversation null
            if (selectIndex !in node.messages.indices) return@mutateRemoteConversation null
            val newer = ts > node.selectAt ||
                (ts == node.selectAt && device < node.selectDevice.ifBlank { localDeviceName() })
            if (!newer) return@mutateRemoteConversation null
            conv.copy(
                messageNodes = conv.messageNodes.map { n ->
                    if (n.id == nodeId) n.copy(selectIndex = selectIndex, selectAt = ts, selectDevice = device) else n
                }
            )
        }
    }.onFailure { Log.w(TAG, "applyRemoteBranch failed", it) }.getOrDefault(false)

    /**
     * 对端 token/chunk 增量：thinking / answer 分开追加到对应 part。
     * seq 只做幂等，streamId 变化（网络重试）时清掉旧流内容，避免重试前缀残留。
     */
    suspend fun applyRemoteTokenDelta(
        conversationId: Uuid,
        messageId: Uuid,
        nodeId: Uuid?,
        createdAt: String,
        streamId: String,
        seq: Long,
        eventType: String,
        text: String,
        assistantId: Uuid? = null,
    ): Boolean = runCatching {
        val isThinking = eventType == SyncPayloadCodec.EVENT_THINKING
        if (!isThinking && eventType != SyncPayloadCodec.EVENT_ANSWER) return@runCatching false
        if (text.isEmpty()) return@runCatching true

        val key = RemoteStreamKey(messageId, eventType)
        val last = remoteStreamLastSeq[key] ?: 0L
        if (seq <= last) return@runCatching true
        remoteStreamLastSeq[key] = seq

        val active = remoteStreamActive[key]
        val resetStream = active != streamId
        if (resetStream) remoteStreamActive[key] = streamId
        trimRemoteStreamState()

        mutateRemoteConversation(conversationId, assistantId) { conv ->
            upsertRemoteStreamDelta(
                conv = conv,
                messageId = messageId,
                nodeId = nodeId,
                createdAt = createdAt,
                text = text,
                isThinking = isThinking,
                resetStream = resetStream,
            )
        }
    }.onFailure { Log.w(TAG, "applyRemoteTokenDelta failed", it) }.getOrDefault(false)

    private suspend fun mutateRemoteConversation(
        conversationId: Uuid,
        assistantId: Uuid?,
        transform: (Conversation) -> Conversation?,
    ): Boolean {
        val session = sessionManager.get(conversationId)
        if (session != null && session.isInitialized) {
            val changed = session.tryUpdate(transform)
            if (changed != null) session.flush()
            return true
        }
        val conv = conversationRepo.getConversationById(conversationId)
            ?: ensureRemoteConversation(conversationId, assistantId)
        val updated = transform(conv) ?: return true
        conversationRepo.updateConversation(updated)
        return true
    }

    private suspend fun ensureRemoteConversation(conversationId: Uuid, assistantId: Uuid?): Conversation {
        val existing = conversationRepo.getConversationById(conversationId)
        if (existing != null) return existing
        val settings = settingsStore.awaitLoaded()
        val targetAssistant = assistantId
            ?.takeIf { id -> settings.assistants.any { it.id == id } }
            ?: settings.getCurrentAssistant().id
        val created = Conversation.ofId(conversationId, assistantId = targetAssistant)
        conversationRepo.insertConversation(created)
        return created
    }

    private fun upsertRemoteUserMessage(
        conv: Conversation,
        messageId: Uuid,
        nodeId: Uuid?,
        createdAt: String,
        parts: List<UIMessagePart>,
    ): Conversation? {
        val existingNodeIndex = conv.messageNodes.indexOfFirst { node -> node.messages.any { it.id == messageId } }
        if (existingNodeIndex >= 0) {
            // 已存在：正文事件与图片事件分两次到达，或是对账先落地了 content:// 版本。
            // 用 mergeUserMessageParts 取正文更完整者、图片取并集择优：
            // 正文先到图片后到能补图，图片先到正文后到也不丢图。
            val node = conv.messageNodes[existingNodeIndex]
            val mi = node.messages.indexOfFirst { it.id == messageId }
            val old = node.messages[mi]
            val incoming = UIMessage(
                id = messageId,
                role = MessageRole.USER,
                parts = parts,
                createdAt = parseRemoteCreatedAt(createdAt),
            )
            val upgraded = ConversationMergeEngine.mergeUserMessageParts(old, incoming)
            if (upgraded.parts == old.parts) return null
            val nodes = conv.messageNodes.toMutableList()
            nodes[existingNodeIndex] = node.copy(messages = node.messages.toMutableList().also { it[mi] = upgraded })
            return conv.copy(
                messageNodes = ConversationMergeEngine.sortedNodes(nodes),
                updateAt = java.time.Instant.now(),
            )
        }
        val message = UIMessage(
            id = messageId,
            role = MessageRole.USER,
            parts = parts,
            createdAt = parseRemoteCreatedAt(createdAt),
        )
        val node = MessageNode(id = nodeId ?: Uuid.random(), messages = listOf(message), selectIndex = 0)
        return conv.copy(
            messageNodes = ConversationMergeEngine.sortedNodes(conv.messageNodes + node),
            updateAt = java.time.Instant.now(),
        )
    }

    private fun upsertRemoteStreamDelta(
        conv: Conversation,
        messageId: Uuid,
        nodeId: Uuid?,
        createdAt: String,
        text: String,
        isThinking: Boolean,
        resetStream: Boolean,
    ): Conversation? {
        val nodeIndex = conv.messageNodes.indexOfFirst { node -> node.messages.any { it.id == messageId } }
        if (nodeIndex >= 0) {
            val node = conv.messageNodes[nodeIndex]
            val mi = node.messages.indexOfFirst { it.id == messageId }
            val old = node.messages[mi]
            // 最终原文已经落库后，迟到的流式块不能再回退它
            if (old.role != MessageRole.ASSISTANT || old.finishedAt != null) return null
            val parts = old.parts.toMutableList()
            if (resetStream) {
                parts.removeAll { part ->
                    if (isThinking) part is UIMessagePart.Reasoning else part is UIMessagePart.Text
                }
            }
            val partIndex = parts.indexOfFirst { part ->
                if (isThinking) part is UIMessagePart.Reasoning else part is UIMessagePart.Text
            }
            if (partIndex >= 0) {
                parts[partIndex] = if (isThinking) {
                    val reasoning = parts[partIndex] as UIMessagePart.Reasoning
                    reasoning.copy(reasoning = reasoning.reasoning + text, finishedAt = null)
                } else {
                    val part = parts[partIndex] as UIMessagePart.Text
                    part.copy(text = part.text + text)
                }
            } else {
                parts += if (isThinking) {
                    UIMessagePart.Reasoning(reasoning = text, finishedAt = null)
                } else {
                    UIMessagePart.Text(text)
                }
            }
            val updated = old.copy(parts = parts, finishedAt = null)
            val nodes = conv.messageNodes.toMutableList().also { nodes ->
                nodes[nodeIndex] = node.copy(messages = node.messages.toMutableList().also { msgs ->
                    msgs[mi] = updated
                })
            }
            return conv.copy(
                messageNodes = ConversationMergeEngine.sortedNodes(nodes),
                updateAt = java.time.Instant.now(),
            )
        }

        val targetNodeId = nodeId ?: return null
        val part = if (isThinking) {
            UIMessagePart.Reasoning(reasoning = text, finishedAt = null)
        } else {
            UIMessagePart.Text(text)
        }
        val provisional = UIMessage(
            id = messageId,
            role = MessageRole.ASSISTANT,
            parts = listOf(part),
            createdAt = parseRemoteCreatedAt(createdAt),
            finishedAt = null,
        )
        val nodes = conv.messageNodes.toMutableList()
        val existing = nodes.indexOfFirst { it.id == targetNodeId }
        if (existing >= 0) {
            val node = nodes[existing]
            nodes[existing] = node.copy(messages = node.messages + provisional)
        } else {
            nodes += MessageNode(id = targetNodeId, messages = listOf(provisional), selectIndex = 0)
        }
        return conv.copy(
            messageNodes = ConversationMergeEngine.sortedNodes(nodes),
            updateAt = java.time.Instant.now(),
        )
    }

    /**
     * 对端原始 StreamChunk 增量：复用 A 端同一个 StreamChunkHandler 按序喂入，得到与 A 端
     * 逐字节一致的消息结构——文本、思考、工具调用、服务端工具全是原生 part，顺序天然是
     * 「消息→工具调用→消息」，无需任何伪文本重建，全程无感。
     *
     * seq 只做幂等；换 streamId（A 端网络重试）时丢弃旧状态机重建，避免重试前缀残留。
     * 每条流两台状态机（handler + base 消息）必须配对缓存——handler 内部记录 part 下标，
     * 与 base.parts 一一对应，分开缓存会导致下标错位。
     */
    suspend fun applyRemoteChunk(
        conversationId: Uuid,
        messageId: Uuid,
        nodeId: Uuid?,
        createdAt: String,
        streamId: String,
        seq: Long,
        text: String,
        assistantId: Uuid? = null,
        remoteDevice: String = "",
    ): Boolean = runCatching {
        val decoded = decodeSyncChunk(text) ?: return@runCatching true
        val chunk = decoded.chunk
        // A 端随 chunk 带来的真实模型 id：拿不到就退回 assistantId（至少不是空），
        // 让 B 端能显示正确的模型名与头像，而不是缺「deepseek-flash」标签。
        val remoteModelId = decoded.modelId?.let { runCatching { Uuid.parse(it) }.getOrNull() }
            ?: assistantId

        // seq 幂等：同一 messageId 的所有 chunk 共用一个游标（不按事件类型拆分），
        // 保证严格有序、不重复应用。
        val seqKey = RemoteStreamKey(messageId, SyncPayloadCodec.EVENT_CHUNK)
        val last = remoteStreamLastSeq[seqKey] ?: 0L
        if (seq <= last) return@runCatching true
        remoteStreamLastSeq[seqKey] = seq

        val streamKey = RemoteChunkKey(messageId, streamId)
        var state = remoteChunkStates[streamKey]
        if (state == null) {
            trimRemoteStreamState() // 先清理，避免误删刚创建的 state
            // 新流（或重试换流）：从一条空的助手消息开始，与 A 端 stepStart 对齐。
            val base = UIMessage(
                id = messageId,
                role = MessageRole.ASSISTANT,
                parts = emptyList(),
                createdAt = parseRemoteCreatedAt(createdAt),
                finishedAt = null,
                modelId = remoteModelId, // A 端带来的真实模型 id，B 端据此显示模型名/头像
            )
            state = RemoteChunkState(StreamChunkHandler(null), base)
            remoteChunkStates[streamKey] = state
        }

        // 关键：handler.handle 只在末尾不是 ASSISTANT 时新建消息；base 本身就是 ASSISTANT，
        // 所以这里返回的 single() 就是更新后的同一条消息（id 保持 messageId）。
        state.base = state.handler.handle(listOf(state.base), chunk).single()
        val updated = state.base

        mutateRemoteConversation(conversationId, assistantId) { conv ->
            upsertRemoteChunkMessage(conv, updated, nodeId, remoteDevice)
        }
    }.onFailure { Log.w(TAG, "applyRemoteChunk failed", it) }.getOrDefault(false)

    /** 把 handler 还原出的整条助手消息替换进会话（按 messageId 定位），无则新建 node。 */
    private fun upsertRemoteChunkMessage(
        conv: Conversation,
        message: UIMessage,
        nodeId: Uuid?,
        remoteDevice: String = "",
    ): Conversation? {
        val nodeIndex = conv.messageNodes.indexOfFirst { node -> node.messages.any { it.id == message.id } }
        if (nodeIndex >= 0) {
            val node = conv.messageNodes[nodeIndex]
            val mi = node.messages.indexOfFirst { it.id == message.id }
            val nodes = conv.messageNodes.toMutableList().also { ns ->
                ns[nodeIndex] = node.copy(messages = node.messages.toMutableList().also { msgs -> msgs[mi] = message })
            }
            return conv.copy(messageNodes = ConversationMergeEngine.sortedNodes(nodes), updateAt = java.time.Instant.now())
        }
        val targetNodeId = nodeId ?: return null
        val nodes = conv.messageNodes.toMutableList()
        val existing = nodes.indexOfFirst { it.id == targetNodeId }
        val selectAt = message.createdAt.toInstant(TimeZone.UTC).toEpochMilliseconds()
        if (existing >= 0) {
            val node = nodes[existing]
            // 新分支到达对端：保留旧分支，并自动切到刚生成的新分支
            nodes[existing] = node.copy(
                messages = node.messages + message,
                selectIndex = node.messages.size,
                selectAt = selectAt,
                selectDevice = remoteDevice,
            )
        } else {
            nodes += MessageNode(
                id = targetNodeId,
                messages = listOf(message),
                selectIndex = 0,
                selectAt = selectAt,
                selectDevice = remoteDevice,
            )
        }
        return conv.copy(messageNodes = ConversationMergeEngine.sortedNodes(nodes), updateAt = java.time.Instant.now())
    }

    /**
     * 一轮生成结束时清掉该会话的流式状态机，避免长期累积；最终原文由对账按 messageId 覆盖。
     * messageId 为空时按会话粒度兜底清理。
     */
    fun clearRemoteChunkState(messageId: Uuid?) {
        if (messageId == null) {
            remoteChunkStates.clear()
            return
        }
        remoteChunkStates.entries.removeIf { it.key.messageId == messageId }
    }

    private fun trimRemoteStreamState() {
        if (remoteStreamLastSeq.size <= 512 && remoteStreamActive.size <= 512 &&
            remoteChunkStates.size <= 128
        ) return
        remoteStreamLastSeq.clear()
        remoteStreamActive.clear()
        // 异常中断（没收到 done）的流状态机可能残留；超阈值整体清理，
        // 下一块 chunk 会用 (messageId, streamId) 重建，不会丢内容。
        remoteChunkStates.clear()
    }

    fun getGenerationJobStateFlow(conversationId: Uuid): Flow<Job?> =
        sessionManager.getGenerationJobStateFlow(conversationId)

    fun getProcessingStatusFlow(conversationId: Uuid): StateFlow<String?> =
        sessionManager.getProcessingStatusFlow(conversationId)

    fun getReplyMessageIdFlow(conversationId: Uuid): StateFlow<Uuid?> =
        sessionManager.getReplyMessageIdFlow(conversationId)

    fun getGenerationStartedAtFlow(conversationId: Uuid): StateFlow<Long?> =
        sessionManager.getGenerationStartedAtFlow(conversationId)

    fun getConversationJobs(): Flow<Map<Uuid, Job?>> = sessionManager.getConversationJobs()

    /** 任务槽里的任务在做什么，槽空着时是 null */
    fun getActivityFlow(conversationId: Uuid): Flow<SessionActivity?> =
        sessionManager.getActivityFlow(conversationId)

    private fun launchGenerationJob(
        conversationId: Uuid,
        keepAliveInBackground: Boolean = true,
        activity: SessionActivity = SessionActivity.Generating,
        block: suspend () -> Unit,
    ): Job {
        if (!keepAliveInBackground) return appScope.launch(start = CoroutineStart.LAZY) { block() }

        return appScope.launch(start = CoroutineStart.LAZY) {
            val generationId = Uuid.random()
            val foregroundStarted = ChatGenerationForegroundService.acquire(
                context = context,
                generationId = generationId,
                conversationId = conversationId,
                activity = activity,
            )
            try {
                block()
            } finally {
                if (foregroundStarted) {
                    ChatGenerationForegroundService.release(context, generationId)
                }
            }
        }
    }

    // ---- 初始化对话 ----

    /** 会话是否已经落库；内存里没有这个会话时按已落库处理 */
    fun isConversationPersisted(conversationId: Uuid): Boolean =
        sessionManager.snapshot().firstOrNull { it.id == conversationId }?.existsInDatabase ?: true

    /**
     * 加载会话并把当前助手切成会话所属的助手。
     * 会话还不存在时用 [assistantId] 新建（为空则用当前助手）：显式传入，避免其他会话初始化时并发改了当前助手。
     */
    suspend fun initializeConversation(conversationId: Uuid, assistantId: Uuid? = null) {
        withLoadedSession(conversationId, newConversationAssistantId = assistantId) { session ->
            settingsStore.selectAssistant(session.state.value.assistantId)
        }
    }

    private suspend fun ensureInitialized(session: ConversationSession) {
        session.initialize(
            load = { loadConversation(session.id) },
            create = { newConversation(session.id) },
        )
    }

    /** 持有会话引用并确保已加载后执行 [block]；[createIfMissing] 为 false 时数据库里没有就抛 NotFoundException */
    private suspend fun <T> withLoadedSession(
        conversationId: Uuid,
        createIfMissing: Boolean = true,
        newConversationAssistantId: Uuid? = null,
        block: suspend (ConversationSession) -> T,
    ): T = sessionManager.withSession(conversationId) { session ->
        session.initialize(
            load = { loadConversation(conversationId) },
            create = {
                if (!createIfMissing) throw NotFoundException("Conversation not found")
                newConversation(conversationId, newConversationAssistantId)
            },
        )
        block(session)
    }

    // 带上助手的预设消息；[assistantId] 为空或助手已被删除时用当前助手
    private suspend fun newConversation(conversationId: Uuid, assistantId: Uuid? = null): Conversation {
        val settings = settingsStore.awaitLoaded()
        val assistant = assistantId?.let { settings.getAssistantById(it) } ?: settings.getCurrentAssistant()
        return Conversation.ofId(
            id = conversationId,
            assistantId = assistant.id,
            newConversation = true
        ).updateCurrentMessages(assistant.presetMessages)
    }

    // 引入会话配置之前创建的会话没有固定配置，加载时按助手当前的值补上，之后不再随助手变化。
    private suspend fun loadConversation(conversationId: Uuid): Conversation? {
        val conversation = conversationRepo.getConversationById(conversationId) ?: return null
        // settingsFlow 在启动初期还是占位值，固定配置必须基于真实设置
        val bound = conversation.bindConfig(settingsStore.awaitLoaded())
        if (bound !== conversation) conversationRepo.updateConversationConfig(bound)
        // 修复历史遗留的同步顺序错误：UI 按列表顺序展示，指纹却按 node id 规范化，
        // 所以「用户问题晚于助手回答落库」不会被差异对账发现。加载时顺手纠正。
        val normalized = ConversationMergeEngine.normalize(bound) ?: return bound
        conversationRepo.updateConversation(normalized)
        return normalized
    }

    /**
     * 加载会话后在最新状态上修改并落库。
     * 删除消息或切换分支也可能解除工具审批阻塞，落库后重新检查队列。
     */
    private suspend fun mutate(conversationId: Uuid, transform: (Conversation) -> Conversation): Conversation =
        withLoadedSession(conversationId) { session ->
            session.update(transform)
            session.flush().also { dispatchInbox(conversationId) }
        }

    // 只删上次落库时引用、这次落库不再引用的文件；只在内存里出现过的文件宁可漏删也不误删
    private fun deleteUnreferencedFiles(previous: Conversation, current: Conversation) {
        val session = sessionManager.get(current.id)
        val queuedFiles = (session?.inbox?.state?.value?.messages.orEmpty() +
            listOfNotNull(session?.submittingMessage))
            .flatMap { it.parts }.localFileUrls().map { it.toUri() }
        val retainedFiles = (current.files + queuedFiles).toSet()
        val deletedFiles = previous.files.filter { it !in retainedFiles }
        if (deletedFiles.isNotEmpty()) {
            filesManager.deleteChatFiles(deletedFiles)
            Log.w(TAG, "deleteUnreferencedFiles: $deletedFiles")
        }
    }

    // ---- 发送消息 ----

    fun getInboxFlow(conversationId: Uuid): StateFlow<InboxState> =
        sessionManager.getInboxFlow(conversationId)

    /** 删除收件箱里的一项：用户输入连同只被它引用的附件一起删，通知直接丢弃 */
    fun removeInboxItem(conversationId: Uuid, itemId: Uuid) {
        (sessionManager.get(conversationId)?.inbox?.remove(itemId) as? QueuedMessage)
            ?.let(::cleanupQueuedAttachments)
        dispatchInbox(conversationId)
    }

    fun beginEditQueuedMessage(conversationId: Uuid, messageId: Uuid): QueuedMessage? =
        sessionManager.get(conversationId)?.inbox?.beginEdit(messageId)

    fun finishEditQueuedMessage(
        conversationId: Uuid,
        messageId: Uuid,
        parts: List<UIMessagePart>? = null
    ) {
        sessionManager.get(conversationId)?.inbox?.finishEdit(messageId, parts)
            ?.let(::cleanupQueuedAttachments)
        dispatchInbox(conversationId)
    }

    private fun cleanupQueuedAttachments(previous: QueuedMessage) {
        val candidates = previous.parts.localFileUrls()
        if (candidates.isEmpty()) return
        appScope.launch {
            try {
                // 未打开的会话及未选中的分支也可能引用同一附件。
                val persistedReferences =
                    candidates.filter { conversationRepo.hasFileReference(it) }.toSet()
                // 数据库查询挂起期间队列可能已推进，删除前重新读取内存引用。
                val currentSessions = sessionManager.snapshot()
                val unusedFiles = unreferencedQueuedAttachmentUrls(
                    previous = previous,
                    conversations = currentSessions.map { it.state.value },
                    pendingMessages = currentSessions.flatMap {
                        it.inbox.state.value.messages + listOfNotNull(it.submittingMessage)
                    },
                ) - persistedReferences
                if (unusedFiles.isNotEmpty()) {
                    filesManager.deleteChatFiles(unusedFiles.map { it.toUri() })
                }
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                // 无法确认引用时保留文件，避免误删。
                Log.w(TAG, "Failed to clean queued attachments", e)
            }
        }
    }

    fun resumeInbox(conversationId: Uuid) {
        sessionManager.get(conversationId)?.inbox?.resume()
        dispatchInbox(conversationId)
    }

    fun sendMessage(conversationId: Uuid, content: List<UIMessagePart>, answer: Boolean = true) {
        if (content.isEmptyInputMessage()) return
        val session = sessionManager.getOrCreate(conversationId)
        synchronized(session) {
            // 用户主动发消息 = 明确的"继续"信号。上一轮失败会 pause 队列，
            // 旧逻辑只在队列空时 resume，导致失败后残留消息把队列永久锁死（一直转圈、必须重启）。
            // 现在无条件恢复；工具审批场景另有 isAwaitingToolApproval 保护，不会被绕过。
            session.inbox.resume()
            session.inbox.enqueue(content, answer)
            dispatchInbox(conversationId)
        }
    }

    /** Enqueue immediately; the result belongs to this item even after edits or later turns. */
    fun enqueueVoiceMessage(conversationId: Uuid, text: String): Deferred<String?> {
        val session = sessionManager.getOrCreate(conversationId)
        val reply = CompletableDeferred<String?>()
        synchronized(session) {
            check(text.isNotBlank()) { context.getString(R.string.chat_page_voice_empty) }
            check(!session.inbox.state.value.paused || session.inbox.state.value.messages.isEmpty()) {
                context.getString(R.string.chat_page_voice_resume_queue)
            }
            check(!session.state.value.isAwaitingToolApproval) {
                context.getString(R.string.chat_page_voice_tools_before_resume)
            }
            if (session.inbox.state.value.messages.isEmpty()) session.inbox.resume()
            session.inbox.enqueue(listOf(UIMessagePart.Text(text)), reply = reply)
            dispatchInbox(conversationId)
        }
        return reply
    }

    /**
     * 放入一条运行时通知，例如后台命令结束。
     * 正在生成时这一轮在下一步请求模型前取走；空闲时主动开一轮，不用等用户再发消息。
     */
    fun postNotice(conversationId: Uuid, key: String, notice: UIMessagePart.Notice) {
        sessionManager.getOrCreate(conversationId).inbox.post(key, notice)
        dispatchInbox(conversationId)
    }

    /** 会话空闲时从收件箱开始下一轮：先发用户输入，只剩通知时单独开一轮 */
    private fun dispatchInbox(conversationId: Uuid): Job? {
        val session = sessionManager.get(conversationId) ?: return null
        synchronized(session) {
            if (!session.canStartNextTurn) return null
            return when (val next = session.inbox.takeNext() ?: return null) {
                is InboxTurn.Message -> {
                    session.submittingMessage = next.message
                    sendQueuedMessage(session, next.message)
                }

                InboxTurn.Notices -> sendQueuedNotices(session)
            }
        }
    }

    private fun sendQueuedMessage(session: ConversationSession, queued: QueuedMessage): Job {
        val conversationId = session.id
        // 新消息开始初始化前就清掉旧回复，初始化失败或任务启动前取消也不能留下旧预览。
        session.replyMessageId.value = null
        val job = launchGenerationJob(
            conversationId = conversationId,
            keepAliveInBackground = queued.answer,
        ) {
            try {
                ensureInitialized(session)
                finishInterruptedPendingTools(session)

                val assistant = settingsStore.awaitLoaded().getStoredAssistantOf(session.state.value)
                val processedContent = queued.parts.replaceUserRegexes(assistant)

                val previousIds = session.state.value.currentMessages.mapTo(HashSet()) { it.id }
                // 等待中的通知存成用户消息之前的节点：写进回复的话，重新生成时就丢了。
                // 不回复时留在收件箱，这一轮结束后单独开一轮
                val notices = if (queued.answer) session.inbox.takeNotices() else emptyList()
                // 用户问题必须和 A 端本地显示走同一条路径：构造 USER 消息 -> MessageNode -> session.flush。
                val userMessage = UIMessage(role = MessageRole.USER, parts = processedContent)
                val userNode = userMessage.toMessageNode()
                session.update {
                    it.copy(
                        messageNodes = it.messageNodes +
                            listOfNotNull(notices.takeIf { n -> n.isNotEmpty() }?.toNoticeNode()) +
                            userNode,
                    )
                }
                session.flush()

                // 先同步用户问题，再进入模型生成；有序镜像队列保证 token 不会排到它前面。
                val syncSessionId = Uuid.random()
                val userText = userMessage.toText()
                // 关键：正文与图片彻底分离。EVENT_USER 只带纯文字，体积恒定、必达；
                // 图片走独立的 EVENT_USER_IMAGE，任何一步失败都只丢图片，绝不拖累正文上屏。
                // 旧实现把几百 KB 的 base64 塞进 EVENT_USER.text，一处失败整条消息（含文字）全丢。
                runCatching {
                    syncMirror.onRealtimeEvent(
                        conversationId = conversationId.toString(),
                        sessionId = syncSessionId.toString(),
                        assistantId = assistant.id.toString(),
                        messageId = userMessage.id.toString(),
                        nodeId = userNode.id.toString(),
                        createdAt = userMessage.createdAt.toString(),
                        streamId = "",
                        seq = 1L,
                        eventType = SyncPayloadCodec.EVENT_USER,
                        text = userText,
                    )
                }.onFailure { Log.w(TAG, "sync user text failed", it) }

                // 图片单独一条：本地 content/file uri 在 B 端无效，读成压缩 data URI。
                // 每张图单独兜底；压缩/编码失败只影响图片，正文已经独立发出。
                val imageUris = runCatching {
                    processedContent.filterIsInstance<UIMessagePart.Image>()
                        .mapNotNull { part -> runCatching { context.localImageToDataUri(part.url) }.getOrNull() }
                }.getOrDefault(emptyList())
                if (imageUris.isNotEmpty()) {
                    runCatching {
                        syncMirror.onRealtimeEvent(
                            conversationId = conversationId.toString(),
                            sessionId = syncSessionId.toString(),
                            assistantId = assistant.id.toString(),
                            messageId = userMessage.id.toString(),
                            nodeId = userNode.id.toString(),
                            createdAt = userMessage.createdAt.toString(),
                            streamId = "",
                            seq = 2L,
                            eventType = SyncPayloadCodec.EVENT_USER_IMAGE,
                            text = encodeUserWire(userText, imageUris),
                        )
                    }.onFailure { Log.w(TAG, "sync user images failed", it) }
                }
                session.submittingMessage = null

                // 开始补全
                val result = if (queued.answer) runTurn(session, syncSessionId = syncSessionId) else null

                queued.reply?.completeWith(runCatching {
                    check(result != TurnResult.Failed) { context.getString(R.string.chat_page_voice_generation_failed) }
                    check((result as? TurnResult.Finished)?.reason !is AgentFinishReason.AwaitingApproval) {
                        context.getString(R.string.chat_page_voice_tool_approval)
                    }
                    session.state.value.currentMessages
                        .filter { it.id !in previousIds && it.role == MessageRole.ASSISTANT }
                        .joinToString("\n") { it.toText() }
                })
                // Voice owns playback, including when its observer has already left the page.
                // The ordinary autoplay collector must not read a late voice reply again.
                if (queued.reply == null) _generationDoneFlow.emit(conversationId)
            } catch (e: Exception) {
                queued.reply?.completeExceptionally(e)
                e.printStackTrace()
                reportFailure(session, e, R.string.error_title_send_message)
            }
        }
        job.invokeOnCompletion { cause ->
            if (cause != null) queued.reply?.completeExceptionally(cause)
            synchronized(session) {
                if (session.submittingMessage?.id == queued.id) session.submittingMessage = null
            }
        }
        session.setJob(job)
        return job
    }

    /** 只有通知在等时开的一轮：通知存成一个 user 节点，模型的回复是它的下一个节点 */
    private fun sendQueuedNotices(session: ConversationSession): Job {
        val conversationId = session.id
        session.replyMessageId.value = null
        val job = launchGenerationJob(conversationId = conversationId) {
            try {
                // 通知来自已经开始过的会话；会话刚被删除时不能重新创建
                session.initialize(
                    load = { loadConversation(conversationId) },
                    create = { throw NotFoundException("Conversation not found") },
                )
                // 加载前不知道是否在等审批；审批后执行完工具，这一轮会自己取走通知
                if (session.state.value.isAwaitingToolApproval) return@launchGenerationJob
                val notices = session.inbox.takeNotices()
                if (notices.isEmpty()) return@launchGenerationJob
                // 存成 user 节点：重新生成和分支都和普通消息一样
                session.update { it.copy(messageNodes = it.messageNodes + notices.toNoticeNode()) }
                session.flush()
                runTurn(session)
                _generationDoneFlow.emit(conversationId)
            } catch (e: NotFoundException) {
                Log.w(TAG, "sendQueuedNotices: conversation $conversationId not found, dropping notices")
                session.inbox.takeNotices()
            } catch (e: Exception) {
                reportFailure(session, e, R.string.error_title_generation)
            }
        }
        session.setJob(job)
        return job
    }

    private fun List<UIMessagePart.Notice>.toNoticeNode() =
        UIMessage(role = MessageRole.USER, parts = this).toMessageNode()

    // 发送、重新生成和审批失败时报告错误并暂停队列，排队的消息等用户处理完再继续
    private fun reportFailure(session: ConversationSession, error: Exception, @StringRes title: Int) {
        if (error is CancellationException) throw error
        session.inbox.pause()
        addError(error, session.id, title = context.getString(title))
    }

    // ---- 重新生成消息 ----

    /** 重新生成用户消息时去掉它之后的节点再回复；重新生成助手消息时在它的节点上新开一个分支 */
    fun regenerateAtMessage(conversationId: Uuid, messageId: Uuid) {
        val session = sessionManager.getOrCreate(conversationId)
        synchronized(session) {
            val previousJob = session.getJob()
            val job = launchGenerationJob(conversationId = conversationId) {
                try {
                    // 前任若因后台/断网挂起，无超时的 join 会让"重新生成"永久转圈，必须重启。
                    // 超时就取消前任继续，保证界面总能恢复。
                    if (withTimeoutOrNull(PREVIOUS_JOB_WAIT_TIMEOUT_MS) { previousJob?.join() } == null) {
                        previousJob?.cancel(CancellationException("previous generation timed out"))
                    }
                    session.replyMessageId.value = null
                    ensureInitialized(session)
                    val node = session.state.value.getMessageNodeByMessageId(messageId)
                        ?: return@launchGenerationJob

                    if (node.role == MessageRole.USER) {
                        session.tryUpdate { conversation ->
                            val index = conversation.messageNodes.indexOfFirst { it.id == node.id }
                            // 查找之后这条消息被删掉了
                            if (index == -1) return@tryUpdate null
                            conversation.copy(messageNodes = conversation.messageNodes.take(index + 1))
                        } ?: return@launchGenerationJob
                        session.flush()
                        runTurn(session)
                    } else {
                        runTurn(session, regenerateNodeId = node.id)
                    }

                    _generationDoneFlow.emit(conversationId)
                } catch (e: Exception) {
                    reportFailure(session, e, R.string.error_title_regenerate_message)
                }
            }

            session.setJob(job)
        }
    }

    // ---- 处理工具调用审批 ----

    fun handleToolApproval(
        conversationId: Uuid,
        toolCallId: String,
        approved: Boolean,
        reason: String = "",
        answer: String? = null,
    ) {
        val session = sessionManager.getOrCreate(conversationId)
        synchronized(session) {
            val previousJob = session.getJob()

            val hasOtherPendingTools = session.state.value.currentMessages.any { message ->
                message.getTools().any { it.isPending && it.toolCallId != toolCallId }
            }

            val job = launchGenerationJob(
                conversationId = conversationId,
                keepAliveInBackground = !hasOtherPendingTools,
            ) {
                try {
                    afterPreviousGeneration(previousJob, PREVIOUS_JOB_WAIT_TIMEOUT_MS) {
                        ensureInitialized(session)
                        val newApprovalState = when {
                            answer != null -> ToolApprovalState.Answered(answer)
                            approved -> ToolApprovalState.Approved
                            else -> ToolApprovalState.Denied(reason)
                        }

                        val updated = session.tryUpdate { it.withToolApproval(toolCallId, newApprovalState) }
                            ?: return@afterPreviousGeneration
                        session.flush()

                        // Only continue generation when all pending tools are handled
                        if (!updated.isAwaitingToolApproval) {
                            runTurn(session)
                        }

                        _generationDoneFlow.emit(conversationId)
                    }
                } catch (e: Exception) {
                    reportFailure(session, e, R.string.error_title_tool_approval)
                }
            }

            session.setJob(job, cancelPrevious = false)
        }
    }

    // ---- 生成回复 ----

    /**
     * 生成一轮回复：请求模型、执行工具，直到模型不再调用工具、有工具需要审批或达到步数上限。
     *
     * 默认接着当前分支的末尾回复；[regenerateNodeId] 不为空时只发送这个节点之前的消息，回复作为它的新分支。
     * 发送的最后一条是助手消息时从它继续（比如审批之后），回复写回那条消息。
     * 开了自动压缩时，工具执行完发现上下文占用达到阈值就在这里压缩，之后的步骤写进检查点后面新的一条回复。
     * 失败时报告错误、暂停消息队列并返回 [TurnResult.Failed]；取消时直接抛出。
     */
    private suspend fun runTurn(
        session: ConversationSession,
        regenerateNodeId: Uuid? = null,
        syncSessionId: Uuid? = null,
    ): TurnResult {
        val conversationId = session.id
        // 双设备同步：一轮生成对应一个 sessionId；seq 贯穿用户问题之后的全部增量和控制事件。
        val syncSession = syncSessionId ?: Uuid.random()
        val syncSeq = AtomicLong(1L)
        var syncStreamId = Uuid.random().toString()
        var syncAssistantId: Uuid? = null
        var syncLastNodeId: Uuid? = null
        var syncLastMessageId: Uuid? = null

        fun emitSyncControl(eventType: String, text: String) {
            runCatching {
                syncMirror.onRealtimeEvent(
                    conversationId = conversationId.toString(),
                    sessionId = syncSession.toString(),
                    assistantId = syncAssistantId?.toString().orEmpty(),
                    messageId = syncLastMessageId?.toString().orEmpty(),
                    nodeId = syncLastNodeId?.toString().orEmpty(),
                    createdAt = "",
                    streamId = syncStreamId,
                    seq = syncSeq.incrementAndGet(),
                    eventType = eventType,
                    text = text,
                )
            }
        }

        fun mirrorProviderChunk(message: UIMessage, chunk: StreamChunk, replyNodeId: Uuid) {
            // 原始 chunk 原样序列化推送：文本/思考/工具/服务端工具/Start/End/Finish 全部按顺序
            // 发给 B，B 端用同一个 StreamChunkHandler 复现，得到与 A 端一致的消息结构和顺序。
            // 空增量（TextDelta/ReasoningDelta 的 text 为空）跳过，减少无意义传输，但 Start/End
            // 等结构事件必须保留——它们决定 part 的边界和顺序。
            when (chunk) {
                is StreamChunk.TextDelta -> if (chunk.text.isEmpty()) return
                is StreamChunk.ReasoningDelta -> if (chunk.text.isEmpty()) return
                is StreamChunk.ImageDelta -> if (chunk.data.isEmpty()) return
                else -> Unit
            }
            runCatching {
                syncMirror.onRealtimeEvent(
                    conversationId = conversationId.toString(),
                    sessionId = syncSession.toString(),
                    assistantId = syncAssistantId?.toString().orEmpty(),
                    messageId = message.id.toString(),
                    nodeId = replyNodeId.toString(),
                    createdAt = message.createdAt.toString(),
                    streamId = syncStreamId,
                    seq = syncSeq.incrementAndGet(),
                    eventType = SyncPayloadCodec.EVENT_CHUNK,
                    text = chunk.encodeForSync(message.modelId?.toString().orEmpty()),
                )
            }
        }

        // 双设备同步：生成开始主动通知对端（旁路镜像，异常不影响主流程）
        runCatching { syncMirror.onStatus(conversationId.toString(), "started") }
        // 先清理上一轮状态；确定历史后，仅为真正的续写恢复消息 ID。
        session.replyMessageId.value = null
        // 生成开始前失败时通知只用来取消 Live Update，用不到发送者名称
        var senderName = ""
        try {
            val settings = settingsStore.awaitLoaded()
            // 清掉上一轮的建议；没法继续执行的工具调用发给模型会被拒绝，先去掉。
            // 重新生成时只清理要发给模型的节点，被重新生成的节点保持原样，旧回复留作分支
            val conversation = session.update { latest ->
                val untilNode = regenerateNodeId
                    ?.let { nodeId -> latest.messageNodes.indexOfFirst { it.id == nodeId } }
                    ?.takeIf { it != -1 }
                    ?: latest.messageNodes.size
                latest.copy(chatSuggestions = emptyList()).withoutUnresumableToolCalls(untilNode)
            }

            var target = replyTargetOf(conversation, regenerateNodeId)
            // 接着上一条助手消息写时就是它，否则等第一次输出。要在 createContext 之前换掉，
            // 它会挂起也可能失败，期间或失败后不能还指着上一轮的回复
            session.replyMessageId.value = target.continuedMessageId
            // 中途压缩把检查点插在回复之后；重新生成较早的消息时后面还有别的节点，不压缩
            val canCompress = regenerateNodeId == null || conversation.messageNodes.lastOrNull()?.id == regenerateNodeId

            val turn = requestFactory.createContext(settings, conversation)
            syncAssistantId = turn.assistant.id
            senderName = if (turn.assistant.useAssistantAvatar) {
                turn.assistant.name.ifEmpty { context.getString(R.string.assistant_page_default_assistant) }
            } else {
                turn.model.displayName
            }
            warnIfToolsUnavailable(turn, conversationId)

            var finishReason: AgentFinishReason? = null
            // 上一段是压缩后新开的；摘要加系统提示词本身就超过阈值时再压也没用，这一轮不再压缩
            var afterCompression = false
            var compressionUseless = false
            var lastCheckpoint = TimeSource.Monotonic.markNow()
            try {
                while (true) {
                    val replyNodeId = target.nodeId
                    val freshReply = afterCompression
                    val (request, hooks) = requestFactory.createAgent(
                        turn = turn,
                        messages = target.history,
                        processingStatus = session.processingStatus,
                        takePendingParts = session.inbox::takeNotices,
                        pauseAfterTools = pause@{ message ->
                            if (!canCompress || compressionUseless) return@pause false
                            // 同一条回复只试一次，压缩失败后接着它写时不再重试
                            if (message.id == session.autoCompressedReplyId) return@pause false
                            if (!reachesAutoCompressThreshold(turn.model, message.contextTokens())) return@pause false
                            if (freshReply && (message.stepCount ?: 0) <= 1) {
                                compressionUseless = true
                                return@pause false
                            }
                            true
                        },
                        streamChunkObserver = { message, chunk ->
                            mirrorProviderChunk(message, chunk, replyNodeId)
                        },
                    )
                    finishReason = null
                    runAgent(request, hooks).flowOn(Dispatchers.IO).collect { event ->
                        when (event) {
                            is AgentEvent.MessageUpdated -> {
                                // 生成过程中只有网络重试的提示会留着，收到新内容说明重试已经成功
                                session.processingStatus.value = null
                                session.update {
                                    it.upsertMessage(
                                        nodeId = replyNodeId,
                                        message = event.message,
                                        selectAt = System.currentTimeMillis(),
                                        selectDevice = localDeviceName(),
                                    )
                                }
                                session.replyMessageId.value = event.message.id
                                // 流式正文已经由 provider chunk 钩子按 token 增量同步，
                                // 这里只记住最后一次消息身份，供 done/error 控制事件携带。
                                syncLastNodeId = replyNodeId
                                syncLastMessageId = event.message.id
                                // 通知等边缘副作用由 ChatNotificationManager 消费；
                                // tryEmit 不挂起，事件丢失只影响单次通知更新，不能反压生成链
                                appEventBus.tryEmit(
                                    AppEvent.ChatGenerationUpdate(conversationId, event.message, senderName)
                                )
                                // 平时等这一轮结束才落库，中途进程崩溃或被杀时整轮的操作都没了 (#2377)。
                                // 工具执行完是完整的一步，只在这里存，不会把生成到一半的内容写进库
                                if (event.message.endsWithExecutedTool() &&
                                    lastCheckpoint.elapsedNow() >= TurnCheckpointInterval
                                ) {
                                    lastCheckpoint = TimeSource.Monotonic.markNow()
                                    saveTurnCheckpoint(session)
                                }
                            }

                            is AgentEvent.Retrying -> {
                                logRetry(event.attempt)
                                session.processingStatus.value = retryStatus(event.attempt)
                                // 重试会从本步开头重新吐 token：换一个 streamId，让 B 端清掉旧流再追加。
                                syncStreamId = Uuid.random().toString()
                                emitSyncControl(
                                    SyncPayloadCodec.EVENT_STATUS,
                                    "retry:${event.attempt.retry}",
                                )
                            }

                            is AgentEvent.Finished -> {
                                Log.i(TAG, "runTurn: finished (${event.reason})")
                                finishReason = event.reason
                                // 不在这里发 finished：此刻会话内存还没 flush，
                                // 对端如果马上来拉摘要会拿到旧内容。改到 finally 落库后发。
                            }
                        }
                    }
                    if (finishReason != AgentFinishReason.Paused) break

                    afterCompression = compressMidTurn(session)
                    // 压缩成功：检查点在末尾，新开一条回复；失败：接着刚才那条回复写
                    target = replyTargetOf(session.state.value, regenerateNodeId = null)
                    session.replyMessageId.value = target.continuedMessageId
                }
            } finally {
                withContext(NonCancellable) {
                    session.processingStatus.value = null
                    // 可能被取消了，或者意外结束，兜底保存
                    val finished = session.finishGeneration()
                    // finished 必须晚于 flush：对端收到后立刻对账，必须能拿到完整原文。
                    // 取消/失败时 finishReason 为空，由下面的 catch 发 failed，不在这里误报完成。
                    if (finishReason != null) {
                        runCatching {
                            syncMirror.onStatus(conversationId.toString(), "finished:$finishReason")
                        }
                        // 新分支/重生成结束后把当前选中分支推给对端，必须在 done 之前入队。
                        val branchId = syncLastNodeId
                        if (branchId != null) {
                            finished.messageNodes.firstOrNull { it.id == branchId }?.let { node ->
                                emitSyncControl(
                                    SyncPayloadCodec.EVENT_BRANCH,
                                    SyncPayloadCodec.encodeBranchText(
                                        nodeId = node.id.toString(),
                                        selectIndex = node.selectIndex,
                                        ts = node.selectAt,
                                        device = node.selectDevice.ifBlank { localDeviceName() },
                                    ),
                                )
                            }
                        }
                        // done 是控制事件，必须在原文 flush 之后入队；B 端收到后做最终对账验证。
                        emitSyncControl(SyncPayloadCodec.EVENT_DONE, finishReason.toString())
                    }
                    // 生成结束：取消 Live Update 通知，后台时发送完成通知
                    appEventBus.emit(
                        AppEvent.ChatGenerationEnded(
                            conversationId = conversationId,
                            senderName = senderName,
                            contentPreview = finished.currentMessages.lastOrNull()
                                ?.toText()?.take(50)?.trim() ?: "",
                        )
                    )
                }
            }

            val reason = checkNotNull(finishReason)
            // 等待审批时这一轮还没结束，标题、建议和记忆整理等审批之后再做
            if (reason !is AgentFinishReason.AwaitingApproval) {
                sessionManager.launchWithSession(conversationId) { generateTitle(conversationId) }
                sessionManager.launchWithSession(conversationId) { generateSuggestion(conversationId) }
                if (turn.assistant.enableMemory) memoryConsolidationScheduler.onTurnFinished(session.state.value)
            }
            return TurnResult.Finished(reason)
        } catch (e: CancellationException) {
            runCatching { syncMirror.onStatus(conversationId.toString(), "failed:cancelled") }
            emitSyncControl(SyncPayloadCodec.EVENT_ERROR, "cancelled")
            appEventBus.tryEmit(AppEvent.ChatGenerationEnded(conversationId, senderName, null))
            throw e
        } catch (e: InvalidMcpServerNamesException) {
            session.inbox.pause()
            addError(
                error = IllegalStateException(
                    context.getString(R.string.error_mcp_invalid_server_name, e.names.joinToString(", "))
                ),
                conversationId = conversationId,
            )
            runCatching { syncMirror.onStatus(conversationId.toString(), "failed:mcp") }
            emitSyncControl(SyncPayloadCodec.EVENT_ERROR, "mcp")
            return TurnResult.Failed
        } catch (e: Exception) {
            // 兜底取消 Live Update 通知（生成开始前失败时上面的 finally 不会执行）
            runCatching { syncMirror.onStatus(conversationId.toString(), "failed:error") }
            emitSyncControl(SyncPayloadCodec.EVENT_ERROR, "error")
            appEventBus.tryEmit(AppEvent.ChatGenerationEnded(conversationId, senderName, null))
            session.inbox.pause()
            e.printStackTrace()
            addError(e, conversationId, title = context.getString(R.string.error_title_generation))
            Logging.log(TAG, "runTurn: $e")
            Logging.log(TAG, e.stackTraceToString())
            return TurnResult.Failed
        } catch (e: OutOfMemoryError) {
            // 组装请求体时一次性分配上百 MB（多张大图的 base64）会 OOM。它不是 Exception，
            // 不接住就只会落到 AppScope 打日志，界面看不到任何错误 (#2365)。
            // 抛出后那块大分配已随栈展开释放，可以继续运行
            runCatching { syncMirror.onStatus(conversationId.toString(), "failed:oom") }
            emitSyncControl(SyncPayloadCodec.EVENT_ERROR, "oom")
            appEventBus.tryEmit(AppEvent.ChatGenerationEnded(conversationId, senderName, null))
            session.inbox.pause()
            Log.e(TAG, "runTurn: out of memory", e)
            Logging.log(TAG, "runTurn: $e")
            addError(
                IllegalStateException(
                    "Out of memory while building the request. The conversation likely contains too many " +
                        "or too large images; remove some of them or start a new conversation.",
                    e
                ),
                conversationId,
                title = context.getString(R.string.error_title_generation)
            )
            return TurnResult.Failed
        }
    }

    // 中途落库只是多一层保险，失败了不影响这一轮继续，结束时还会再存一次
    private suspend fun saveTurnCheckpoint(session: ConversationSession) {
        try {
            session.flush()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Log.w(TAG, "Failed to save turn checkpoint for ${session.id}", e)
        }
    }

    // 模型不支持工具调用时，搜索和 MCP 工具都不会生效，提醒一下
    private fun warnIfToolsUnavailable(turn: ChatTurnContext, conversationId: Uuid) {
        if (ModelAbility.TOOL in turn.model.abilities) return
        if (shouldUseExternalWebSearch(turn.assistant, turn.model) ||
            mcpManager.getAllAvailableTools(turn.assistant).isNotEmpty()
        ) {
            addError(
                IllegalStateException(context.getString(R.string.tools_warning)),
                conversationId,
                title = context.getString(R.string.error_title_tool_unavailable)
            )
        }
    }

    private fun logRetry(attempt: RetryAttempt) {
        Log.w(
            TAG,
            "Provider connection failed, retrying in ${attempt.delay} (${attempt.retry}/${attempt.maxRetries})",
            attempt.cause,
        )
    }

    private fun retryStatus(attempt: RetryAttempt): String {
        val reason = when (attempt.cause) {
            is UnknownHostException -> R.string.chat_generation_network_unknown_host
            is SocketTimeoutException -> R.string.chat_generation_network_timeout
            is ConnectException, is NoRouteToHostException -> R.string.chat_generation_network_unreachable
            else -> R.string.chat_generation_network_disconnected
        }
        return context.getString(
            R.string.chat_generation_network_retrying,
            context.getString(reason),
            attempt.retry,
            attempt.maxRetries,
        )
    }

    private suspend fun finishInterruptedPendingTools(session: ConversationSession) {
        session.tryUpdate { it.cancelInterruptedTools() }
        session.flush()
    }

    // ---- 生成标题 ----

    suspend fun generateTitle(
        conversationId: Uuid,
        force: Boolean = false
    ): Unit = withContext(Dispatchers.IO) {
        withLoadedSession<Unit>(conversationId) { session ->
            val incarnation = session.incarnation
            val conversation = session.state.value
            if (!force && conversation.title.isNotBlank()) return@withLoadedSession

            val settings = settingsStore.awaitLoaded()
            // 关掉自动生成后只跳过对话结束时的自动调用，手动重新生成照常执行
            if (!force && !settings.enableAutoTitle) return@withLoadedSession

            runCatching {
                val title = metaGenerator.generateTitle(settings, conversation)
                val titleAt = System.currentTimeMillis()
                val titleDevice = localDeviceName()
                // 只写标题这一列：这时可能已经在生成下一轮，不能把还没生成完的内容一起落库。
                // 生成期间会话被删除的话不写入
                session.updateMetadata(
                    transform = { it.copy(title = title, titleAt = titleAt, titleDevice = titleDevice) },
                    persist = { conversationRepo.updateTitle(conversationId, title, titleAt, titleDevice) },
                    expectedIncarnation = incarnation,
                )
                // 双设备同步：标题生成后即时推给对端（首轮对话本地尚无标题，
                // A 生成完必须对 B 可见，不能等 30s 对账）。异常不影响主流程。
                runCatching {
                    syncMirror.onRealtimeEvent(
                        conversationId = conversationId.toString(),
                        sessionId = conversationId.toString(),
                        assistantId = "",
                        messageId = "",
                        nodeId = "",
                        createdAt = "",
                        streamId = "",
                        seq = 1L,
                        eventType = SyncPayloadCodec.EVENT_TITLE,
                        text = SyncPayloadCodec.encodeStampText(titleAt, titleDevice, title),
                    )
                }
            }.onFailure {
                it.printStackTrace()
                addError(
                    error = it,
                    conversationId = conversationId,
                    title = context.getString(R.string.error_title_generate_title),
                    solution = ChatErrorSolution.CheckFastModelSettings,
                )
            }
        }
    }

    // ---- 生成建议 ----

    private suspend fun generateSuggestion(conversationId: Uuid): Unit = withContext(Dispatchers.IO) {
        sessionManager.withSession<Unit>(conversationId) { session ->
            runCatching {
                val settings = settingsStore.awaitLoaded()
                if (!settings.enableSuggestion) return@runCatching

                // 上一轮的建议在这一轮开始时已经清掉了
                ensureInitialized(session)
                val incarnation = session.incarnation
                val suggestions = metaGenerator.generateSuggestions(settings, session.state.value)
                    ?: return@runCatching

                // 只写建议这一列，理由同标题
                session.updateMetadata(
                    transform = { it.copy(chatSuggestions = suggestions) },
                    persist = { conversationRepo.updateChatSuggestions(conversationId, suggestions) },
                    expectedIncarnation = incarnation,
                )
            }.onFailure {
                it.printStackTrace()
            }
        }
    }

    // ---- 压缩对话历史 ----

    /**
     * 开始把上一个检查点之后的消息压缩成摘要检查点，不等它完成。
     *
     * 压缩和生成一样在会话的任务槽里跑：聊天页显示压缩中，切换对话、离开页面都不影响，停止生成可以取消；
     * 失败报告到这个对话的错误里。返回失败只表示没能开始，比如正在生成。
     *
     * [keepRecentMessages] 为 0 时压缩全部消息，请求和上一轮对话前缀一致，缓存命中最好；
     * 大于 0 时最近的这些消息不参与压缩、留在检查点之后，对话已经超出模型上下文、整段发不出去时用来缩小压缩请求。
     */
    suspend fun compressConversation(
        conversationId: Uuid,
        additionalPrompt: String,
        keepRecentMessages: Int = 0,
    ): Result<Unit> = runCatching {
        withLoadedSession(conversationId) { session ->
            synchronized(session) {
                // 生成中的回复还没写完，压缩不到它，检查点也不能插到它前面。
                // 等审批时允许压缩：保留区可以把待审批的工具留在检查点之后
                check(session.getJob() == null) { context.getString(R.string.chat_page_compress_blocked_generating) }
                launchCompressionJob(
                    session = session,
                    additionalPrompt = additionalPrompt,
                    keepRecentMessages = keepRecentMessages,
                    clearSuggestions = true,
                ) { result ->
                    // 停止生成取消的不算失败，addError 会忽略
                    result.onFailure { e ->
                        addError(e, session.id, title = context.getString(R.string.error_title_compress_conversation))
                    }
                }
            }
        }
    }

    /**
     * 回复结束后上下文占用达到设置的比例时开一个任务自动压缩，返回这个任务；不需要压缩时返回 null。
     * 上一轮失败或被停止时队列是暂停的，这时不压缩，等用户恢复队列、下一轮结束后再看。
     */
    private fun launchAutoCompressIfNeeded(session: ConversationSession): Job? {
        synchronized(session) {
            val settings = settingsStore.settingsFlow.value
            if (!settings.enableAutoCompress || !session.isInitialized) return null
            if (!session.canStartNextTurn || session.inbox.state.value.paused) return null
            val conversation = session.state.value
            val reply = conversation.currentMessages.lastOrNull { it.role == MessageRole.ASSISTANT } ?: return null
            if (reply.id == session.autoCompressedReplyId) return null
            // 已经压缩过的话检查点在回复之后，这里取到的是 null
            val model = settings.getChatModelOf(conversation) ?: return null
            if (!reachesAutoCompressThreshold(model, conversation.lastContextTokens())) return null

            session.autoCompressedReplyId = reply.id
            return launchCompressionJob(
                session = session,
                additionalPrompt = "",
                keepRecentMessages = 0,
                // 建议是这一轮刚生成的，自动压缩不清掉
                clearSuggestions = false,
            ) { result ->
                result.onFailure { e ->
                    Log.w(TAG, "Auto compression failed", e)
                    // 这一轮的回复已经完成，压缩失败不暂停队列；取消时 addError 会忽略
                    addError(e, session.id, title = context.getString(R.string.error_title_auto_compress))
                }
            }
        }
    }

    /**
     * 开一个压缩任务占住任务槽，调用方须持有会话锁并确认槽是空的。
     *
     * 和生成共用任务槽：期间界面显示加载中，新消息照常排队、压缩完再发，停止生成能取消它，
     * 重新生成会取消它，审批会排在它后面。[onResult] 恰好调用一次，取消时收到 CancellationException。
     * 失败只交给 [onResult]，任务本身正常结束，免得被当成生成失败暂停收件箱。
     */
    private fun launchCompressionJob(
        session: ConversationSession,
        additionalPrompt: String,
        keepRecentMessages: Int,
        clearSuggestions: Boolean,
        onResult: (Result<Unit>) -> Unit,
    ): Job {
        // 成功回调之后、任务结束之前被取消的话完成回调还会再报一次取消，只认第一次
        val delivered = AtomicBoolean(false)
        val deliver = { result: Result<Unit> -> if (delivered.compareAndSet(false, true)) onResult(result) }
        val job = launchGenerationJob(conversationId = session.id, activity = SessionActivity.Compressing) {
            session.processingStatus.value = context.getString(R.string.chat_page_compressing)
            try {
                insertCompressionCheckpoint(session, additionalPrompt, keepRecentMessages, clearSuggestions)
                deliver(Result.success(Unit))
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                deliver(Result.failure(e))
            } finally {
                session.processingStatus.value = null
            }
        }
        // 包括任务还没进入函数体就被取消的情况
        job.invokeOnCompletion { cause -> if (cause != null) deliver(Result.failure(cause)) }
        session.setJob(job, activity = SessionActivity.Compressing)
        return job
    }

    private fun reachesAutoCompressThreshold(model: Model, contextTokens: Int?): Boolean {
        val settings = settingsStore.settingsFlow.value
        if (!settings.enableAutoCompress || contextTokens == null || model.contextLength <= 0) return false
        return contextTokens >= model.contextLength * settings.autoCompressThreshold
    }

    /**
     * 一轮回复的中途压缩上下文：这时回复里的工具都已经执行完，把到它为止的全部消息压成检查点。
     * 在生成任务里直接做，任务槽和前台服务一直占着，停止生成同样能取消。
     *
     * @return 是否压缩成功；失败时报告错误，这一轮照常继续
     */
    private suspend fun compressMidTurn(session: ConversationSession): Boolean {
        val reply = session.state.value.currentMessages.lastOrNull { it.role == MessageRole.ASSISTANT }
        session.autoCompressedReplyId = reply?.id
        // 压缩前把已经生成的内容存下来
        session.finishGeneration()
        session.setActivity(SessionActivity.Compressing)
        session.processingStatus.value = context.getString(R.string.chat_page_compressing)
        return try {
            insertCompressionCheckpoint(
                session = session,
                additionalPrompt = "",
                keepRecentMessages = 0,
                clearSuggestions = false,
                midTurn = true,
            )
            true
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            Log.w(TAG, "Mid-turn compression failed", e)
            addError(e, session.id, title = context.getString(R.string.error_title_auto_compress))
            false
        } finally {
            session.processingStatus.value = null
            // 被取消时任务槽可能已经换成别的任务，不能改它的状态
            if (currentCoroutineContext().isActive) session.setActivity(SessionActivity.Generating)
        }
    }

    /**
     * 把上一个检查点之后、最近 [keepRecentMessages] 条之前的消息压缩成摘要检查点。
     * 只在占着任务槽的任务里调用：期间别的生成开始时会先取消它，提交时不用再检查是否在生成。
     */
    private suspend fun insertCompressionCheckpoint(
        session: ConversationSession,
        additionalPrompt: String,
        keepRecentMessages: Int,
        clearSuggestions: Boolean,
        midTurn: Boolean = false,
    ) {
        val conversation = session.state.value
        val nodes = conversation.messageNodes
        val checkpointIndex = nodes.indexOfLast { it.currentMessage.isContextCheckpoint }
        // 压缩范围是 (checkpointIndex, endIndex)，之后的节点原样保留
        val endIndex = nodes.size - keepRecentMessages.coerceAtLeast(0)
        // 上一个检查点之后没有可压缩的消息
        if (endIndex <= checkpointIndex + 1) {
            throw IllegalStateException(
                context.getString(
                    if (keepRecentMessages > 0) {
                        R.string.chat_page_compress_not_enough_messages
                    } else {
                        R.string.chat_page_compress_nothing_to_compress
                    }
                )
            )
        }
        // 未完成的工具调用没有结果，请求会被服务端拒绝；压到检查点之前也再不会执行。
        // 保留区里的不发给压缩请求，压缩后照常留在检查点之后，不用检查
        check(nodes.subList(checkpointIndex + 1, endIndex).none { node ->
            node.currentMessage.getTools().any { it.isPending || it.canResumeExecution }
        }) { context.getString(R.string.chat_page_compress_handle_pending_tools) }

        // 必须和对话用同一个模型、同一套请求组装，才能命中提示词缓存
        val turn = requestFactory.createContext(settingsStore.awaitLoaded(), conversation)
        val summary = requestFactory.generateCompressionSummary(
            turn = turn,
            messages = conversation.currentMessages.take(endIndex),
            compressPrompt = buildCompressPrompt(
                additionalPrompt = additionalPrompt,
                locale = Locale.getDefault().displayName,
                midTurn = midTurn,
            ),
        )

        // 原消息原样保留，摘要插在压缩范围的最后一条消息之后。摘要生成期间对话可能已变化，
        // 因此按节点定位插入到最新状态。
        session.update { latest ->
            val updated = latest.insertContextCheckpoint(
                afterNodeId = nodes[endIndex - 1].id,
                summary = summary,
            ) ?: throw IllegalStateException(
                context.getString(R.string.chat_page_compress_conversation_changed)
            )
            if (clearSuggestions) updated.copy(chatSuggestions = emptyList()) else updated
        }
        session.flush()
    }

    // ---- 聊天页配置 ----

    /**
     * 聊天页对助手的修改：会话持有的字段只改当前会话，其余写回助手设置。
     *
     * @param update 接收会话视角下的助手，返回修改后的助手
     */
    suspend fun updateChatAssistant(conversationId: Uuid, update: (Assistant) -> Assistant) {
        withLoadedSession(conversationId) { session ->
            val settings = settingsStore.awaitLoaded()
            val conversation = session.state.value
            val stored = settings.getStoredAssistantOf(conversation)
            val updated = update(settings.getAssistantOf(conversation))
            val assistant = updated.withoutConversationFields(conversation, stored)
            session.updateMetadata(
                transform = { it.withAssistantUpdate(updated, settings) },
                persist = conversationRepo::updateConversationConfig,
            )
            if (assistant != stored) {
                settingsStore.update { latest ->
                    latest.copy(assistants = latest.assistants.map { if (it.id == assistant.id) assistant else it })
                }
            }
        }
    }

    /**
     * 切换搜索方式，传 null 的一项保持不变。
     * 模型内置搜索在会话开始前是模型自身的开关，开始后固定在会话上。
     */
    suspend fun updateChatSearch(
        conversationId: Uuid,
        enableWebSearch: Boolean? = null,
        builtInSearch: Boolean? = null,
    ) {
        withLoadedSession(conversationId) { session ->
            val conversation = session.state.value
            if (conversation.config != null) {
                session.updateMetadata(
                    transform = {
                        it.copy(
                            config = it.config?.let { config ->
                                config.copy(
                                    enableWebSearch = enableWebSearch ?: config.enableWebSearch,
                                    builtInSearch = builtInSearch ?: config.builtInSearch,
                                )
                            }
                        )
                    },
                    persist = conversationRepo::updateConversationConfig,
                )
                return@withLoadedSession
            }
            settingsStore.update { settings ->
                val assistant = settings.getAssistantOf(conversation)
                val model = settings.getChatModelOf(conversation)
                settings.copy(
                    assistants = if (enableWebSearch == null) {
                        settings.assistants
                    } else {
                        settings.assistants.map {
                            if (it.id == assistant.id) it.copy(enableWebSearch = enableWebSearch) else it
                        }
                    },
                    providers = if (builtInSearch == null || model == null) {
                        settings.providers
                    } else {
                        settings.providers.map { provider ->
                            provider.editModel(
                                model.copy(
                                    tools = if (builtInSearch) {
                                        model.tools + BuiltInTools.Search
                                    } else {
                                        model.tools - BuiltInTools.Search
                                    }
                                )
                            )
                        }
                    },
                )
            }
        }
    }

    // 工作目录和配置一起按列落库；还没落过库的新会话先留在内存里，发出第一条消息时一起写入
    suspend fun updateWorkspaceCwd(conversationId: Uuid, workspaceCwd: String?) {
        withLoadedSession(conversationId) { session ->
            session.updateMetadata(
                transform = { it.copy(workspaceCwd = workspaceCwd) },
                persist = conversationRepo::updateConversationConfig,
            )
        }
    }

    suspend fun updateConversationSystemPrompt(conversationId: Uuid, systemPrompt: String?) {
        updateColumn(
            conversationId = conversationId,
            transform = { it.copy(customSystemPrompt = systemPrompt) },
            persist = { conversationRepo.updateCustomSystemPrompt(conversationId, systemPrompt) },
        )
    }

    suspend fun updateTitle(conversationId: Uuid, title: String) {
        val titleAt = System.currentTimeMillis()
        val titleDevice = localDeviceName()
        updateColumn(
            conversationId = conversationId,
            transform = { it.copy(title = title, titleAt = titleAt, titleDevice = titleDevice) },
            persist = { conversationRepo.updateTitle(conversationId, title, titleAt, titleDevice) },
        )
        runCatching {
            syncMirror.onRealtimeEvent(
                conversationId = conversationId.toString(),
                sessionId = conversationId.toString(),
                assistantId = "",
                messageId = "",
                nodeId = "",
                createdAt = "",
                streamId = "",
                seq = 1L,
                eventType = SyncPayloadCodec.EVENT_TITLE,
                text = SyncPayloadCodec.encodeStampText(titleAt, titleDevice, title),
            )
        }
    }

    /**
     * 用户在聊天页改的单列字段：已落库的会话只写这一列，生成中也不会顺带写入还没生成完的回复；
     * 还没落过库的新会话整份落库，留下记录（没有内容的新会话仍然不写）。
     */
    private suspend fun updateColumn(
        conversationId: Uuid,
        transform: (Conversation) -> Conversation,
        persist: suspend () -> Unit,
    ) {
        withLoadedSession(conversationId) { session ->
            session.updateMetadata(transform, persist = { persist() })
            if (!session.existsInDatabase) session.flush()
        }
    }

    // ---- 会话元数据 ----

    private suspend fun updateConversationMetadata(
        conversationId: Uuid,
        transform: (Conversation) -> Conversation,
        persist: suspend (Conversation) -> Unit,
    ) {
        withLoadedSession(conversationId, createIfMissing = false) { session ->
            session.updateMetadata(transform, persist)
        }
    }

    suspend fun toggleConversationPinned(conversationId: Uuid) {
        updateConversationMetadata(
            conversationId = conversationId,
            transform = { it.copy(isPinned = !it.isPinned) },
            persist = { conversationRepo.updatePinStatus(conversationId, it.isPinned) },
        )
    }

    suspend fun moveConversationToAssistant(conversationId: Uuid, assistantId: Uuid) {
        updateConversationMetadata(
            conversationId = conversationId,
            // 文件夹属于助手，移动后清除原助手的文件夹归属。
            transform = { it.copy(assistantId = assistantId, folderId = null) },
            persist = { conversationRepo.updateConversationAssistant(conversationId, it.assistantId) },
        )
    }

    /**
     * 移动会话到文件夹（folderId 为 null 表示移出到未归类）。
     * 有 session 的会话先改内存，免得之后整份落库时写回旧的文件夹；没有的只改这一列，不必加载整个会话。
     */
    suspend fun moveConversationToFolder(conversationId: Uuid, folderId: Uuid?) {
        if (sessionManager.get(conversationId) == null) {
            conversationRepo.updateConversationFolderId(conversationId, folderId)
            // 写库期间页面可能刚好打开了这个会话，加载时读到的可能是旧值，再同步一次内存
            if (sessionManager.get(conversationId) == null) return
        }
        updateConversationMetadata(
            conversationId = conversationId,
            transform = { it.copy(folderId = folderId) },
            persist = { conversationRepo.updateConversationFolderId(conversationId, folderId) },
        )
    }

    /**
     * 还没开始的新会话跟随抽屉里选中的文件夹，首次落库时归入；已经落库的会话不受影响，移动走 [moveConversationToFolder]。
     */
    suspend fun updateDraftConversationFolder(conversationId: Uuid, folderId: Uuid?) {
        val folder = folderId?.let { folderRepository.getFolderById(it) }
        withLoadedSession(conversationId) { session ->
            session.updateDraft { latest ->
                // 文件夹属于助手：已被删除或不属于会话的助手时不归入
                val target = folder?.takeIf { it.assistantId == latest.assistantId }?.id
                if (latest.folderId == target) latest else latest.copy(folderId = target)
            }
        }
    }

    /**
     * 文件夹内是否存在正在生成回复的会话。
     * 仅活跃 session 可能在生成；内存态 folderId 为权威（移动会先同步内存态）。
     */
    fun hasGeneratingConversationInFolder(folderId: Uuid): Boolean {
        return sessionManager.snapshot().any { it.isGenerating && it.state.value.folderId == folderId }
    }

    /**
     * 删除文件夹（folder_id 归属会被清空，会话本身保留）。
     * 已加载的会话先改内存再删库，之后落库不会写回已删除的文件夹。
     */
    suspend fun deleteFolder(folderId: Uuid) {
        sessionManager.snapshot()
            .filter { it.isInitialized && it.state.value.folderId == folderId }
            .forEach { session ->
                // 这一列由下面删文件夹时统一清空，这里只改内存，不让会话因此变成有未落库的修改
                session.updateMetadata(
                    transform = { if (it.folderId == folderId) it.copy(folderId = null) else it },
                    persist = {},
                )
            }
        folderRepository.deleteFolder(folderId)
    }

    // ---- 删除会话 ----

    /**
     * 删除会话：停掉生成后在会话的写锁内删库，内存换成一个还没落过库的新会话。
     * 还停在这个会话上的页面看到的是空会话，之后再发消息会新建记录，不会写回已删除的那条。
     */
    suspend fun deleteConversation(conversationId: Uuid) {
        val session = sessionManager.getOrCreate(conversationId)
        discardQueuedMessages(session)
        session.replace(newConversation(conversationId), existsInDatabase = false) { previous ->
            conversationRepo.getConversationById(conversationId)?.let { conversationRepo.deleteConversation(it) }
            // 数据库那份不知道只在内存里出现过的附件
            previous?.let { filesManager.deleteChatFiles(it.files) }
        }
        sessionManager.removeIfIdle(session)
        draftStore.discard(conversationId)
        _conversationDeletedFlow.emit(conversationId)
        // 后台命令随会话一起终止, 撤销删除也不会恢复; 终止要等宽限期, 不阻塞删除
        appScope.launch { backgroundShellManager.killConversation(conversationId) }
    }

    suspend fun deleteConversationsOfAssistant(assistantId: Uuid) {
        val persisted = conversationRepo.getConversationsOfAssistant(assistantId).first().map { it.id }
        val loaded = sessionManager.snapshot()
            .filter { it.isInitialized && it.state.value.assistantId == assistantId }
            .map { it.id }
        (persisted + loaded).distinct().forEach { deleteConversation(it) }
    }

    private fun discardQueuedMessages(session: ConversationSession) {
        session.inbox.pause()
        session.inbox.state.value.messages.forEach { queued ->
            (session.inbox.remove(queued.id) as? QueuedMessage)?.let(::cleanupQueuedAttachments)
        }
        session.inbox.takeNotices()
    }

    // ---- 翻译消息 ----

    fun translateMessage(
        conversationId: Uuid,
        message: UIMessage,
        targetLanguage: Locale
    ) {
        appScope.launch(Dispatchers.IO) {
            sessionManager.withSession<Unit>(conversationId) { session ->
                try {
                    ensureInitialized(session)
                    val settings = settingsStore.awaitLoaded()

                    val messageText = message.parts.filterIsInstance<UIMessagePart.Text>()
                        .joinToString("\n\n") { it.text }
                        .trim()

                    if (messageText.isBlank()) return@withSession

                    val loadingText = context.getString(R.string.translating)
                    session.update { it.withTranslation(message.id, loadingText) }

                    translationHandler.translateText(
                        settings = settings,
                        sourceText = messageText,
                        targetLanguage = targetLanguage
                    ) { translatedText ->
                        session.update { it.withTranslation(message.id, translatedText) }
                    }.collect()

                    session.flush()
                } catch (e: Exception) {
                    if (e is CancellationException) throw e
                    if (session.isInitialized) session.update { it.withTranslation(message.id, null) }
                    addError(e, conversationId, title = context.getString(R.string.error_title_translate_message))
                }
            }
        }
    }

    suspend fun clearTranslationField(conversationId: Uuid, messageId: Uuid) {
        mutate(conversationId) { it.withTranslation(messageId, null) }
    }

    // ---- 消息操作 ----

    suspend fun editMessage(
        conversationId: Uuid,
        messageId: Uuid,
        parts: List<UIMessagePart>
    ) {
        if (parts.isEmptyInputMessage()) return
        val settings = settingsStore.awaitLoaded()

        mutate(conversationId) { conversation ->
            conversation.editMessage(messageId, parts.replaceUserRegexes(settings.getStoredAssistantOf(conversation)))
        }
    }

    suspend fun forkConversationAtMessage(
        conversationId: Uuid,
        messageId: Uuid
    ): Conversation {
        val source = withLoadedSession(conversationId) { it.state.value }
        val existingTitles = conversationRepo.getTitlesOfAssistant(source.assistantId)
        val fork = source.fork(messageId, existingTitles, copyFile = ::copyChatFile)
            ?: throw NotFoundException("Message not found")
        // 新会话直接落库，打开时再从数据库加载
        val forkConversation = conversationStore.prepareWrite()(fork)
        conversationRepo.insertConversation(forkConversation)
        memoryConsolidationScheduler.onConversationForked(forkConversation)
        return forkConversation
    }

    private fun copyChatFile(url: String): String =
        filesManager.createChatFilesByContents(listOf(url.toUri())).firstOrNull()?.toString() ?: url

    suspend fun selectMessageNode(
        conversationId: Uuid,
        nodeId: Uuid,
        selectIndex: Int
    ) {
        val selectAt = System.currentTimeMillis()
        val selectDevice = localDeviceName()
        mutate(conversationId) { conversation ->
            val targetNode = conversation.messageNodes.firstOrNull { it.id == nodeId }
                ?: throw NotFoundException("Message node not found")
            if (selectIndex !in targetNode.messages.indices) {
                throw BadRequestException("Invalid selectIndex")
            }
            if (targetNode.selectIndex == selectIndex) return@mutate conversation
            conversation.selectBranch(nodeId, selectIndex, selectAt, selectDevice)
        }
        runCatching {
            syncMirror.onRealtimeEvent(
                conversationId = conversationId.toString(),
                sessionId = conversationId.toString(),
                assistantId = "",
                messageId = "",
                nodeId = nodeId.toString(),
                createdAt = "",
                streamId = "",
                seq = 1L,
                eventType = SyncPayloadCodec.EVENT_BRANCH,
                text = SyncPayloadCodec.encodeBranchText(nodeId.toString(), selectIndex, selectAt, selectDevice),
            )
        }
    }

    // 收藏记录在单独的表里，节点上的标记只用于显示，不需要落库
    suspend fun setNodeFavorite(conversationId: Uuid, nodeId: Uuid, favorite: Boolean) {
        val session = sessionManager.get(conversationId)?.takeIf { it.isInitialized } ?: return
        session.updateMetadata(transform = { it.withNodeFavorite(nodeId, favorite) }, persist = {})
    }

    suspend fun deleteMessage(
        conversationId: Uuid,
        messageId: Uuid,
        failIfMissing: Boolean = true,
    ) {
        mutate(conversationId) { conversation ->
            conversation.deleteMessage(messageId)
                ?: if (failIfMissing) throw NotFoundException("Message not found") else conversation
        }
    }

    suspend fun deleteMessage(
        conversationId: Uuid,
        message: UIMessage,
    ) {
        deleteMessage(conversationId, message.id, failIfMissing = false)
    }

    // 不清理会话缓存
    suspend fun stopGeneration(conversationId: Uuid) {
        val session = sessionManager.get(conversationId) ?: return
        val jobs = synchronized(session) {
            session.inbox.pause()
            session.cancelJobs()
        }
        if (jobs.isEmpty()) return
        jobs.forEach { it.join() }
        if (session.isInitialized) finishInterruptedPendingTools(session)
    }
}

// 一批工具按顺序执行，最后一个有了结果就是都执行完了；模型开始回复后末尾是新内容，不再成立
private fun UIMessage.endsWithExecutedTool(): Boolean =
    (parts.lastOrNull() as? UIMessagePart.Tool)?.isExecuted == true
