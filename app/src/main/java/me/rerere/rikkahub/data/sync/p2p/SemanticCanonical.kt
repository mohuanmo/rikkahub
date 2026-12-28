package me.rerere.rikkahub.data.sync.p2p

import kotlinx.datetime.LocalDateTime
import kotlinx.datetime.TimeZone
import kotlinx.datetime.toInstant
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.JsonUnquotedLiteral
import me.rerere.ai.core.MessageRole
import me.rerere.ai.ui.ModelSnapshot
import me.rerere.ai.ui.ToolApprovalState
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessageAnnotation
import me.rerere.ai.ui.UIMessagePart
import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.model.ConversationConfig
import me.rerere.rikkahub.data.model.MessageNode
import me.rerere.rikkahub.utils.JsonInstant
import java.math.BigDecimal
import java.security.MessageDigest

/**
 * 本地媒体 url → 可移植规范标识的解析器（生产接入时由 SyncImageResolver 提供）。
 * 返回 null 表示无法解析；解析结果只需对同一图片内容跨设备一致即可。
 */
fun interface MediaTokenResolver {
    fun resolve(url: String): String?

    companion object {
        /**
         * 把生产侧 [ToolImageSync.ImageUrlResolver] 包装为带 LRU 缓存的媒体解析器。
         * 本地 file:// / content:// 的压缩解码只在首次摘要计算时执行一次，
         * 避免每轮对账/每段摘要重复解码大图；缓存上限防止图片多的会话占用过多内存。
         */
        fun fromImageResolver(
            resolver: ToolImageSync.ImageUrlResolver,
            maxEntries: Int = 256,
        ): MediaTokenResolver {
            val cache = LinkedHashMap<String, String>(maxEntries, 0.75f, true)
            return MediaTokenResolver { url ->
                if (url.isBlank()) return@MediaTokenResolver null
                synchronized(cache) {
                    cache[url] ?: resolver.resolve(url)?.also { portable ->
                        if (cache.size >= maxEntries) {
                            cache.keys.iterator().next().let { cache.remove(it) }
                        }
                        cache[url] = portable
                    }
                }
            }
        }
    }
}

/**
 * SCU-Sync（Semantic Canonical Units）语义规范单元算法 · L0/L1/L2/L3 层。
 *
 * 第二轮审查修正：
 * - messageHash 不再混入消息 UUID（身份与内容解耦），否则 classifyIdentity 的 S3 分支永不可达；
 * - 媒体 token 不再一刀切为 "media"：data:/http(s): 使用内容/URL 哈希，本地 file/content 可通过
 *   [MediaTokenResolver] 解析为同一可移植标识，既容忍跨设备 url 形式差异，又能检出“换成另一张图”；
 * - parts 顺序：USER 消息容忍 Text/Image 分通道重排（多重集），非 USER 消息保留顺序语义；
 * - annotations（网页引用 url_citation）属于用户可见内容，纳入白名单；
 * - 稳定区只排除「未完成流式助手消息」，不再无条件剔除最后一条用户消息掩盖正文差异；
 *   同时跳过「稳定子集为空」的节点（含其选择），使对端尚未有的流式新节点不误报 CONTENT_DIFF；
 * - 节点消息哈希排序与 mergeNode 的 (createdAt, id) 规范化顺序对齐；
 * - canonical 增加 JCS 数字规范化（1 == 1.0，去除尾随零、整数去指数形式）。
 */
object SemanticCanonical {
    /** 第二轮审查语义变更（身份/内容解耦、媒体 token、JCS 数字、annotations、活动区）后升版 */
    const val CANON_VERSION = "scu-v2"

    private val JSON_NUMBER_REGEX = Regex("""^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$""")

    private fun sha256(text: String): String =
        MessageDigest.getInstance("SHA-256").digest(text.toByteArray(Charsets.UTF_8))
            .joinToString("") { "%02x".format(it) }.take(32)

    // -------------------------------------------------------------------------
    // L1：确定性规范化（JCS 兼容：key UTF-16 排序、数字规范化、整数毫秒时间戳）
    // -------------------------------------------------------------------------

    fun canonicalJson(raw: String, sortArrays: Boolean = false): String {
        if (raw.isBlank()) return ""
        return runCatching {
            canonical(JsonInstant.parseToJsonElement(raw), sortArrays).toString()
        }.getOrDefault(raw)
    }

    @OptIn(ExperimentalSerializationApi::class)
    fun canonical(element: JsonElement, sortArrays: Boolean = false): JsonElement = when (element) {
        is JsonObject -> JsonObject(
            element.entries
                .sortedBy { it.key }
                .associate { it.key to canonical(it.value, sortArrays) }
        )
        is JsonArray -> {
            val normalized = element.map { canonical(it, sortArrays) }
            JsonArray(if (sortArrays) normalized.sortedBy { it.toString() } else normalized)
        }
        is JsonPrimitive -> normalizeNumber(element)
        else -> element
    }

    @OptIn(ExperimentalSerializationApi::class)
    private fun normalizeNumber(p: JsonPrimitive): JsonElement {
        if (p.isString) return p
        val raw = p.content
        if (!JSON_NUMBER_REGEX.matches(raw)) return p
        val normalized = runCatching {
            val bd = BigDecimal(raw).stripTrailingZeros()
            if (bd.scale() <= 0) bd.toBigIntegerExact().toString() else bd.toPlainString()
        }.getOrNull() ?: return p
        return JsonUnquotedLiteral(normalized)
    }

    private fun JsonElement?.orNull(): JsonElement = this ?: JsonNull

    // -------------------------------------------------------------------------
    // L0：语义投影（白名单）
    // -------------------------------------------------------------------------

    /**
     * UIMessage 纯内容语义投影（不含 message.id，供内容寻址与 S3 判定）。
     * 排除：finishedAt / usage / generationTimeMs / lastUsage / stepCount / translation / isSynthetic。
     * 保留 part.metadata（经 key 排序 + 数字规范化）：Claude/Google 的 thoughtSignature、
     * ServerToolMetadata 等是对端续写所需的语义状态，不能简单丢弃；仅靠规范化消除序列化顺序噪音。
     */
    fun projectMessage(message: UIMessage, mediaResolver: MediaTokenResolver? = null): JsonObject {
        val projectedParts = message.parts.map { canonical(projectPart(it, mediaResolver)) }
        val partsArray = if (message.role == MessageRole.USER) {
            JsonArray(projectedParts.sortedBy { it.toString() })
        } else {
            JsonArray(projectedParts)
        }
        val annotationsJson = JsonInstant.parseToJsonElement(
            JsonInstant.encodeToString(ListSerializer(UIMessageAnnotation.serializer()), message.annotations)
        )
        return JsonObject(
            mapOf(
                "role" to JsonPrimitive(message.role.name),
                "createdAt" to JsonPrimitive(message.createdAt.epochMilliUtc()),
                "parts" to partsArray,
                "annotations" to canonical(annotationsJson, sortArrays = true),
                "modelId" to JsonPrimitive(message.modelId?.toString().orEmpty()),
                "modelSnapshot" to canonical(
                    message.modelSnapshot?.let {
                        JsonInstant.parseToJsonElement(JsonInstant.encodeToString(ModelSnapshot.serializer(), it))
                    } ?: JsonNull
                ),
                "isContextCheckpoint" to JsonPrimitive(message.isContextCheckpoint),
            )
        )
    }

    @Suppress("DEPRECATION")
    fun projectPart(part: UIMessagePart, mediaResolver: MediaTokenResolver? = null): JsonElement {
        val meta = canonical(part.metadata ?: JsonNull)
        return when (part) {
            is UIMessagePart.Text -> obj(
                "type" to JsonPrimitive("text"),
                "text" to JsonPrimitive(part.text),
                "metadata" to meta,
            )
            is UIMessagePart.Image -> mediaPart("image", part.url, meta, mediaResolver)
            is UIMessagePart.Video -> mediaPart("video", part.url, meta, mediaResolver)
            is UIMessagePart.Audio -> mediaPart("audio", part.url, meta, mediaResolver)
            is UIMessagePart.Document -> obj(
                "type" to JsonPrimitive("document"),
                "fileName" to JsonPrimitive(part.fileName),
                "mime" to JsonPrimitive(part.mime),
                "media" to JsonPrimitive(mediaToken(part.url, mediaResolver)),
                "metadata" to meta,
            )
            is UIMessagePart.Reasoning -> obj(
                "type" to JsonPrimitive("reasoning"),
                "reasoning" to JsonPrimitive(part.reasoning),
                "reasoningType" to JsonPrimitive(part.reasoningType.name),
                "metadata" to meta,
            )
            is UIMessagePart.Search -> obj("type" to JsonPrimitive("search"), "metadata" to meta)
            is UIMessagePart.ToolCall -> obj(
                "type" to JsonPrimitive("tool_call"),
                "toolCallId" to JsonPrimitive(part.toolCallId),
                "toolName" to JsonPrimitive(part.toolName),
                "arguments" to canonicalTextAsJson(part.arguments),
                "approvalState" to canonical(approvalStateJson(part.approvalState)),
                "metadata" to meta,
            )
            is UIMessagePart.ToolResult -> obj(
                "type" to JsonPrimitive("tool_result"),
                "toolCallId" to JsonPrimitive(part.toolCallId),
                "toolName" to JsonPrimitive(part.toolName),
                "content" to canonical(part.content),
                "arguments" to canonical(part.arguments),
                "metadata" to meta,
            )
            is UIMessagePart.ServerTool -> obj(
                "type" to JsonPrimitive("server_tool"),
                "toolCallId" to JsonPrimitive(part.toolCallId),
                "toolName" to JsonPrimitive(part.toolName),
                "input" to canonical(part.input.orNull()),
                "output" to canonical(part.output.orNull()),
                "status" to JsonPrimitive(part.status.name),
                "metadata" to meta,
            )
            is UIMessagePart.Tool -> obj(
                "type" to JsonPrimitive("tool"),
                "toolCallId" to JsonPrimitive(part.toolCallId),
                "toolName" to JsonPrimitive(part.toolName),
                "input" to canonicalTextAsJson(part.input),
                "output" to JsonArray(part.output.map { canonical(projectPart(it, mediaResolver)) }),
                "approvalState" to canonical(approvalStateJson(part.approvalState)),
                "metadata" to meta,
            )
            is UIMessagePart.Notice -> obj(
                "type" to JsonPrimitive("notice"),
                "title" to JsonPrimitive(part.title),
                "text" to JsonPrimitive(part.text),
                "metadata" to meta,
            )
        }
    }

    fun projectMetadata(conversation: Conversation): JsonObject = obj(
        "id" to JsonPrimitive(conversation.id.toString()),
        "assistantId" to JsonPrimitive(conversation.assistantId.toString()),
        "title" to JsonPrimitive(conversation.title),
        "createAt" to JsonPrimitive(conversation.createAt.toEpochMilli()),
        "isPinned" to JsonPrimitive(conversation.isPinned),
        "customSystemPrompt" to JsonPrimitive(conversation.customSystemPrompt.orEmpty()),
        "folderId" to JsonPrimitive(conversation.folderId?.toString().orEmpty()),
        "workspaceCwd" to JsonPrimitive(conversation.workspaceCwd.orEmpty()),
        "chatSuggestions" to JsonArray(conversation.chatSuggestions.map { JsonPrimitive(it) }),
        "modeInjectionIds" to JsonArray(conversation.modeInjectionIds.map { JsonPrimitive(it.toString()) }.sortedBy { it.toString() }),
        "lorebookIds" to JsonArray(conversation.lorebookIds.map { JsonPrimitive(it.toString()) }.sortedBy { it.toString() }),
        "config" to canonical(
            conversation.config?.let {
                JsonInstant.parseToJsonElement(JsonInstant.encodeToString(ConversationConfig.serializer(), it))
            } ?: JsonNull,
            sortArrays = true, // ConversationConfig 当前仅含 Set 类型集合字段（mcpServers/enabledSkills）
        ),
    )

    // -------------------------------------------------------------------------
    // L2：分层内容寻址 Merkle 指纹
    // -------------------------------------------------------------------------

    /** 纯内容哈希（不含消息 UUID）；与 [classifyIdentity] 配合支持 S3。 */
    fun messageHash(message: UIMessage, mediaResolver: MediaTokenResolver? = null): String =
        sha256("$CANON_VERSION|m|${projectMessage(message, mediaResolver)}")

    /**
     * 节点正文指纹：nodeId + 消息「身份 id → 内容哈希」映射。
     * 消息排序与 [ConversationMergeEngine.mergeNode] 的规范化顺序（createdAt, id）一致。
     */
    fun nodeContentHash(node: MessageNode, mediaResolver: MediaTokenResolver? = null): String =
        nodeContentHashOf(node.id.toString(), node.messages, mediaResolver)

    private fun nodeContentHashOf(
        nodeId: String,
        messages: List<UIMessage>,
        mediaResolver: MediaTokenResolver?,
    ): String = sha256(
        buildString {
            append(CANON_VERSION).append("|n|").append(nodeId).append('|')
            messages
                .sortedWith(compareBy<UIMessage> { it.createdAt }.thenBy { it.id.toString() })
                .forEach { append(it.id).append('=').append(messageHash(it, mediaResolver)).append(';') }
        }
    )

    /**
     * 节点选择指纹：编码 clamp 后的 selectIndex 整数，与 mergeNode 的 safeSelect 对齐，
     * 不纳入 selectAt/selectDevice；messages 列表顺序由 mergeNode 按 (createdAt, id) 统一。
     */
    fun nodeSelectionHash(node: MessageNode): String =
        sha256("$CANON_VERSION|s|${node.id}|${clampSelect(node.selectIndex, node.messages.size)}")

    fun metadataHash(conversation: Conversation): String =
        sha256("$CANON_VERSION|meta|${projectMetadata(conversation)}")

    fun conversationHash(conversation: Conversation, mediaResolver: MediaTokenResolver? = null): String = sha256(
        buildString {
            append(CANON_VERSION).append("|c|")
                .append(metadataHash(conversation)).append('|')
            conversation.messageNodes
                .sortedBy { it.id.toString() }
                .forEach { append(it.id).append('=').append(nodeContentHash(it, mediaResolver)).append(';') }
            append('|')
            conversation.messageNodes
                .sortedBy { it.id.toString() }
                .forEach { append(it.id).append('=').append(nodeSelectionHash(it)).append(';') }
        }
    )

    /** 段落稳定区内容指纹；稳定子集为空（纯活动流式节点）时返回 null */
    fun nodeStableContentHash(node: MessageNode, mediaResolver: MediaTokenResolver? = null): String? {
        val stableMsgs = node.messages.filterNot(::isActiveStreaming)
        return if (stableMsgs.isEmpty()) null
        else nodeContentHashOf(node.id.toString(), stableMsgs, mediaResolver)
    }

    /** 段落稳定区选择指纹；稳定子集为空时返回 null */
    fun nodeStableSelectionHash(node: MessageNode): String? {
        val stableMsgs = node.messages.filterNot(::isActiveStreaming)
        if (stableMsgs.isEmpty()) return null
        return sha256("$CANON_VERSION|ss|${clampSelect(node.selectIndex, stableMsgs.size)}")
    }

    /**
     * 稳定区正文聚合指纹（摘要三段之一）：只排除「未完成流式助手消息」。
     * - 用户消息与已定稿消息全部保留，绝不掩盖正文差异；
     * - 稳定子集为空的节点（例如对端尚未有的纯流式新节点）连同其选择一并跳过，
     *   防止空节点 id 污染稳定根哈希。
     */
    fun stableContentHash(conversation: Conversation, mediaResolver: MediaTokenResolver? = null): String =
        sha256(
            buildString {
                conversation.messageNodes.sortedBy { it.id.toString() }.forEach { node ->
                    val h = nodeStableContentHash(node, mediaResolver) ?: return@forEach
                    append(node.id.toString()).append('=').append(h).append(';')
                }
            }
        )

    /** 稳定区选择聚合指纹（摘要三段之一），与 mergeNode 的 safeSelect 语义对齐 */
    fun stableSelectionHash(conversation: Conversation): String =
        sha256(
            buildString {
                conversation.messageNodes.sortedBy { it.id.toString() }.forEach { node ->
                    val h = nodeStableSelectionHash(node) ?: return@forEach
                    append(node.id.toString()).append('=').append(h).append(';')
                }
            }
        )

    /** 稳定区根哈希：元数据 + 稳定区正文 + 稳定区选择，三段同源保证摘要与判定完全一致 */
    fun stableConversationHash(conversation: Conversation, mediaResolver: MediaTokenResolver? = null): String =
        sha256(
            "$CANON_VERSION|stable|${metadataHash(conversation)}|" +
                "${stableContentHash(conversation, mediaResolver)}|${stableSelectionHash(conversation)}"
        )

    private fun isActiveStreaming(msg: UIMessage): Boolean =
        msg.role == MessageRole.ASSISTANT && msg.finishedAt == null

    // -------------------------------------------------------------------------
    // L3：单一内容判定
    // -------------------------------------------------------------------------

    enum class IdentityVerdict {
        SINGLE_CONTENT,
        SAME_IDENTITY_DIVERGENT,
        DISTINCT_IDENTITY_SAME_CONTENT,
        DISTINCT_CONTENT,
    }

    fun classifyIdentity(
        localId: String,
        localHash: String,
        remoteId: String,
        remoteHash: String,
    ): IdentityVerdict = when {
        localId == remoteId && localHash == remoteHash -> IdentityVerdict.SINGLE_CONTENT
        localId == remoteId -> IdentityVerdict.SAME_IDENTITY_DIVERGENT
        localHash == remoteHash -> IdentityVerdict.DISTINCT_IDENTITY_SAME_CONTENT
        else -> IdentityVerdict.DISTINCT_CONTENT
    }

    // -------------------------------------------------------------------------
    // 工具
    // -------------------------------------------------------------------------

    fun clampSelect(selectIndex: Int, messageCount: Int): Int =
        selectIndex.coerceIn(0, (messageCount - 1).coerceAtLeast(0))

    private fun obj(vararg pairs: Pair<String, JsonElement>): JsonObject = JsonObject(pairs.toMap())

    private fun mediaPart(
        type: String,
        url: String,
        meta: JsonElement,
        resolver: MediaTokenResolver?,
    ): JsonObject = obj(
        "type" to JsonPrimitive(type),
        "media" to JsonPrimitive(mediaToken(url, resolver)),
        "metadata" to meta,
    )

    /**
     * 媒体 token：把「解析后的可移植标识」与「原本就是可移植标识」归一到同一命名空间。
     * 关键：SyncImageResolver 对 data:/http(s): 返回 null，若给 resolver 结果单独加 resolved: 前缀，
     * 发送端 file:// → data: 与接收端已有的 data: 会算出不同 token，造成工具图片同步后永久 CONTENT_DIFF。
     * 仅当无法解析且不是可移植 URL 时降级为 local 常量（避免未接 resolver 时误报）。
     */
    private fun mediaToken(url: String, resolver: MediaTokenResolver?): String {
        val external = if (url.isNotBlank()) runCatching { resolver?.resolve(url) }.getOrNull() else null
        if (!external.isNullOrBlank()) return portableToken(external, allowOpaque = true)
        return portableToken(url, allowOpaque = false)
    }

    private fun portableToken(url: String, allowOpaque: Boolean): String = when {
        url.startsWith("data:") -> "data:" + sha256(url)
        url.startsWith("http://") || url.startsWith("https://") -> "url:" + sha256(url)
        allowOpaque -> "resolved:" + sha256(url)
        else -> "local"
    }

    private fun approvalStateJson(state: ToolApprovalState): JsonElement =
        JsonInstant.parseToJsonElement(JsonInstant.encodeToString(ToolApprovalState.serializer(), state))

    private fun canonicalTextAsJson(raw: String): JsonElement =
        runCatching { canonical(JsonInstant.parseToJsonElement(raw)) }
            .getOrElse { JsonPrimitive(raw) }

    private fun LocalDateTime.epochMilliUtc(): Long =
        toInstant(TimeZone.UTC).toEpochMilliseconds()
}
