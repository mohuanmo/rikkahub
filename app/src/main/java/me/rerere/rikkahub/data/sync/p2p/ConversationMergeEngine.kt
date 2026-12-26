package me.rerere.rikkahub.data.sync.p2p

import me.rerere.ai.core.MessageRole
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessagePart
import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.model.MessageNode
import kotlinx.datetime.LocalDateTime
import kotlinx.datetime.TimeZone
import kotlinx.datetime.toInstant
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import me.rerere.rikkahub.utils.JsonInstant
import kotlin.uuid.Uuid

/**
 * 对话双向合并引擎（纯函数，无 IO，便于单测）。
 *
 * 规范见 /workspace/RikkaHub双设备同步-双向合并规范-v1.md：
 * - 对话/节点/消息三级 UUID 即全局身份；
 * - 元数据按 updateAt LWW，相等时按 deviceName 字典序确定性打破平局；
 * - 节点按 UUID 并集，同节点消息按消息 id 并集；
 * - 节点顺序按「节点内消息最小 createdAt」升序，同值按节点 UUID 平局；
 * - 合并满足幂等 + 交换律 + 结合律，重复执行结果一致（收敛终止）。
 *
 * 注意：本引擎不处理删除（D1 已确认删除不同步）。
 */
object ConversationMergeEngine {

    /**
     * 合并本地与远端同一 id 的对话。返回合并结果与是否发生了变化。
     * [localDeviceName]/[remoteDeviceName] 用于时间相等时的确定性平局判定。
     */
    fun merge(
        local: Conversation,
        remote: Conversation,
        localDeviceName: String,
        remoteDeviceName: String,
    ): MergeResult {
        require(local.id == remote.id) { "merge requires same conversation id" }

        // 元数据：LWW + 确定性平局
        val useRemoteMeta = preferRemote(
            localTs = local.updateAt.toEpochMilli(),
            remoteTs = remote.updateAt.toEpochMilli(),
            localDevice = localDeviceName,
            remoteDevice = remoteDeviceName,
        )

        // 节点：按 UUID 并集
        val localNodes = local.messageNodes.associateBy { it.id }
        val remoteNodes = remote.messageNodes.associateBy { it.id }
        val allNodeIds = localNodes.keys + remoteNodes.keys

        val mergedNodes = allNodeIds.map { nodeId ->
            val l = localNodes[nodeId]
            val r = remoteNodes[nodeId]
            when {
                l == null && r != null -> r
                r == null && l != null -> l
                l != null && r != null -> mergeNode(l, r, localDeviceName, remoteDeviceName)
                else -> error("unreachable")
            }
        }

        // 按消息最早创建时间排序 + UUID 平局（D2）
        val sortedNodes = sortedNodes(mergedNodes)

        val base = if (useRemoteMeta) remote else local
        val legacyTitle = local.titleAt == 0L && remote.titleAt == 0L &&
            local.titleDevice.isBlank() && remote.titleDevice.isBlank()
        val useRemoteTitle = when {
            local.title.isBlank() && remote.title.isNotBlank() -> true
            remote.title.isBlank() && local.title.isNotBlank() -> false
            legacyTitle -> preferRemote(
                localTs = local.updateAt.toEpochMilli(),
                remoteTs = remote.updateAt.toEpochMilli(),
                localDevice = localDeviceName,
                remoteDevice = remoteDeviceName,
            )
            else -> preferStamp(
                localTs = local.titleAt,
                localDevice = local.titleDevice,
                remoteTs = remote.titleAt,
                remoteDevice = remote.titleDevice,
            )
        }
        val merged = base.copy(
            messageNodes = sortedNodes,
            title = if (useRemoteTitle) remote.title else local.title,
            titleAt = if (legacyTitle) 0L else if (useRemoteTitle) remote.titleAt else local.titleAt,
            titleDevice = if (legacyTitle) "" else if (useRemoteTitle) remote.titleDevice else local.titleDevice,
            // updateAt 取双方较新者，避免合并结果的时间倒退
            updateAt = maxOf(local.updateAt, remote.updateAt),
        )

        val changed = merged != local
        return MergeResult(conversation = merged, changed = changed, usedRemoteMeta = useRemoteMeta)
    }

    /**
     * UI 按 [Conversation.messageNodes] 的列表顺序展示分支，而指纹为了收敛会按 node id 排序，
     * 所以「晚到的用户问题被追加到助手回答后面」这种顺序错误不会被差异对账发现。
     * 所有远端写入与会话加载都必须经过这里，把节点顺序恢复成按最早消息时间升序。
     */
    fun sortedNodes(nodes: List<MessageNode>): List<MessageNode> =
        nodes.sortedWith(compareBy<MessageNode> { it.minMessageTime() }.thenBy { it.id.toString() })

    /** 返回顺序规范化后的会话；顺序已正确时返回 null，避免无意义写库。 */
    fun normalize(conversation: Conversation): Conversation? {
        val sorted = sortedNodes(conversation.messageNodes)
        if (sorted == conversation.messageNodes) return null
        return conversation.copy(messageNodes = sorted)
    }

    /** 合并同一 UUID 的节点：消息按 id 并集，同 id 冲突按 createdAt LWW */
    private fun mergeNode(
        local: MessageNode,
        remote: MessageNode,
        localDevice: String,
        remoteDevice: String,
    ): MessageNode {
        val l = local.messages.associateBy { it.id }
        val r = remote.messages.associateBy { it.id }
        val allIds = l.keys + r.keys

        val mergedMessages = allIds.map { id ->
            val lm = l[id]
            val rm = r[id]
            when {
                lm == null && rm != null -> rm
                rm == null && lm != null -> lm
                lm != null && rm != null -> {
                    // 同 id 消息：已完成的原文永远压过流式临时消息；
                    // 两边都完成/都未完成时再按 createdAt + 设备名确定性收敛。
                    val useR = when {
                        rm.finishedAt != null && lm.finishedAt == null -> true
                        lm.finishedAt != null && rm.finishedAt == null -> false
                        else -> preferRemote(
                            localTs = lm.createdAt.toEpochMilli(),
                            remoteTs = rm.createdAt.toEpochMilli(),
                            localDevice = localDevice,
                            remoteDevice = remoteDevice,
                        )
                    }
                    val base = if (useR) rm else lm
                    val other = if (useR) lm else rm
                    // 用户消息：正文与图片分两条事件同步，按 messageId 幂等并集合并，
                    // 正文先到图片后到（反之亦然）都要收敛成同一条完整消息。
                    // 助手消息：只按 url 可移植性择优替换图片，不动正文/工具 part。
                    // 规则与 local/remote 身份无关，两端对同一对消息必得同一结果 ⇒ 收敛。
                    val mergedByRole = if (base.role == MessageRole.USER) {
                        mergeUserMessageParts(base, other)
                    } else {
                        mergeMessageImageUrls(base, other)
                    }
                    // 工具/MCP 输出里的嵌套图片（Tool.output）同样递归按可移植性择优，
                    // 让对端 data URI 不被本端 file:// 覆盖，且规则与 local/remote 身份无关 ⇒ 收敛。
                    ToolImageSync.mergeNestedToolImages(mergedByRole, other)
                }
                else -> error("unreachable")
            }
        }.sortedWith(compareBy<UIMessage> { it.createdAt }.thenBy { it.id.toString() })

        // selectIndex：按 LWW 版本戳裁决，谁最后切换/新增分支谁胜出；不再用消息时间猜。
        val useRemoteSelect = preferStamp(
            localTs = local.selectAt,
            localDevice = local.selectDevice,
            remoteTs = remote.selectAt,
            remoteDevice = remoteDevice,
        )
        val rawSelect = if (useRemoteSelect) remote.selectIndex else local.selectIndex
        val safeSelect = rawSelect.coerceIn(0, (mergedMessages.size - 1).coerceAtLeast(0))
        val winnerAt = if (useRemoteSelect) remote.selectAt else local.selectAt
        val winnerDevice = if (useRemoteSelect) remote.selectDevice else local.selectDevice

        return local.copy(
            messages = mergedMessages,
            selectIndex = safeSelect,
            selectAt = winnerAt,
            selectDevice = winnerDevice,
        )
    }

    /**
     * 远端是否胜出：时间戳大者胜；相等时设备名字典序小者胜。
     * 两边对同一对 (ts, device) 必定算出相同结果 ⇒ 收敛，不震荡。
     */
    internal fun preferRemote(
        localTs: Long,
        remoteTs: Long,
        localDevice: String,
        remoteDevice: String,
    ): Boolean = when {
        remoteTs > localTs -> true
        remoteTs < localTs -> false
        else -> remoteDevice < localDevice // 字典序小者胜
    }

    /**
     * 图片 url 的可移植性：data URI 任意设备都能显示；http(s) 多数可访问；
     * content:// / file:// 只在原始设备有效，跨设备就是「占位在但透明」。
     */
    internal fun imageUrlPortability(url: String): Int = when {
        url.startsWith("data:") -> 2
        url.startsWith("http://") || url.startsWith("https://") -> 1
        else -> 0
    }

    /**
     * 同 id 消息的图片 url 择优：按 Image 出现顺序逐张比较，取更可移植的 url。
     * 只替换 Image part 的 url，正文/时间/角色等一律沿用 base，避免图片通道改写正文。
     * 规则与 local/remote 身份无关 ⇒ 两端对同一对消息必得同一结果，收敛不震荡。
     */
    internal fun mergeMessageImageUrls(base: UIMessage, other: UIMessage): UIMessage {
        val baseImages = base.parts.mapIndexedNotNull { i, p -> if (p is UIMessagePart.Image) i to p else null }
        val otherImages = other.parts.mapIndexedNotNull { i, p -> if (p is UIMessagePart.Image) i to p else null }
        val n = minOf(baseImages.size, otherImages.size)
        if (n == 0) return base
        var replaced = false
        val newParts = base.parts.toMutableList()
        for (i in 0 until n) {
            val (bi, bp) = baseImages[i]
            val (_, op) = otherImages[i]
            if (imageUrlPortability(op.url) > imageUrlPortability(bp.url)) {
                newParts[bi] = bp.copy(url = op.url)
                replaced = true
            }
        }
        return if (replaced) base.copy(parts = newParts) else base
    }

    /**
     * 用户消息正文+图片合并：正文取更长的一方，图片按出现顺序取并集并按可移植性择优。
     * 专用于「正文 EVENT_USER 先到、图片 EVENT_USER_IMAGE 后到」的补图，以及对账落地的
     * content:// 与实时 data: 相遇。规则与 local/remote 身份无关 ⇒ 两端收敛、不震荡。
     */
    internal fun mergeUserMessageParts(base: UIMessage, other: UIMessage): UIMessage {
        val baseText = base.parts.filterIsInstance<UIMessagePart.Text>().maxByOrNull { it.text.length }
        val otherText = other.parts.filterIsInstance<UIMessagePart.Text>().maxByOrNull { it.text.length }
        val bestText = when {
            baseText == null -> otherText
            otherText == null -> baseText
            otherText.text.length > baseText.text.length -> otherText
            else -> baseText
        }
        val baseImages = base.parts.filterIsInstance<UIMessagePart.Image>()
        val otherImages = other.parts.filterIsInstance<UIMessagePart.Image>()
        val images = (0 until maxOf(baseImages.size, otherImages.size)).mapNotNull { i ->
            val b = baseImages.getOrNull(i)
            val o = otherImages.getOrNull(i)
            when {
                b == null -> o
                o == null -> b
                imageUrlPortability(o.url) > imageUrlPortability(b.url) -> o
                else -> b
            }
        }
        val passthrough = base.parts.filter { it !is UIMessagePart.Text && it !is UIMessagePart.Image }
        val merged = buildList {
            if (bestText != null) add(bestText)
            addAll(images)
            addAll(passthrough)
        }
        return if (merged == base.parts) base else base.copy(parts = merged)
    }

    /** LWW 版本戳裁决：时间戳大者胜；相等时设备名字典序小者胜，空设备名视为最旧。 */
    internal fun preferStamp(
        localTs: Long,
        localDevice: String,
        remoteTs: Long,
        remoteDevice: String,
    ): Boolean = when {
        remoteTs > localTs -> true
        remoteTs < localTs -> false
        else -> {
            val l = localDevice.ifBlank { "\uFFFF" }
            val r = remoteDevice.ifBlank { "\uFFFF" }
            r < l
        }
    }

    /** 对话总指纹：元数据 / 正文 / 分支选择三段之和，兼容旧版单指纹语义 */
    fun fingerprint(conversation: Conversation): String = sha256(
        listOf(
            metadataFingerprint(conversation),
            contentFingerprint(conversation),
            selectionFingerprint(conversation),
        ).joinToString("|")
    )

    /**
     * 元数据指纹：标题等字段独立比对，避免标题差异伪装成正文差异。
     *
     * 语义规范化（消除"字段其实一样却反复报元数据不同"）：
     * - chatSuggestions / config 是带嵌套结构的 JSON，两端序列化出的字段顺序、
     *   默认值表达可能不同。用 [canonicalJson] 递归按 key 排序后再比对。
     * - updateAt / titleAt / titleDevice 是各自设备的 LWW 戳，刻意不纳入，
     *   否则两端各自应用消息写不同毫秒数会让指纹永远不相等。
     */
    fun metadataFingerprint(conversation: Conversation): String {
        val sb = StringBuilder()
        sb.append("c|").append(conversation.id).append('|')
            .append(conversation.title).append('|')
            .append(conversation.createAt.toEpochMilli()).append('|')
            .append(conversation.isPinned).append('|')
            .append(conversation.assistantId).append('|')
            .append(conversation.customSystemPrompt.orEmpty()).append('|')
            .append(conversation.folderId).append('|')
            .append(conversation.workspaceCwd.orEmpty()).append('|')
            // chatSuggestions 是有序列表：只排序对象 key，不排序数组元素（顺序有语义）
            .append(canonicalJson(JsonInstant.encodeToString(conversation.chatSuggestions), sortArrays = false)).append('|')
            .append(conversation.modeInjectionIds.sortedBy { it.toString() }.joinToString(",")).append('|')
            .append(conversation.lorebookIds.sortedBy { it.toString() }.joinToString(",")).append('|')
            // config 含 Set（enabledSkills/mcpServers）：连同数组元素一起排序，消除集合迭代顺序差异
            .append(canonicalJson(conversation.config?.let { JsonInstant.encodeToString(it) }.orEmpty(), sortArrays = true))
        return sha256(sb.toString())
    }

    /**
     * JSON 语义规范化：解析成 JsonElement 后递归把所有 JsonObject 的 key 排序，
     * 让「字段顺序不同 / 对象嵌套顺序不同」但内容相同的两份 JSON 得到完全一致的字符串。
     * 解析失败（空串/非 JSON）原样返回，保证纯函数无副作用。
     */
    internal fun canonicalJson(raw: String, sortArrays: Boolean = false): String {
        if (raw.isBlank()) return ""
        return runCatching {
            fun normalize(element: JsonElement): JsonElement = when (element) {
                is JsonObject -> JsonObject(
                    element.entries.sortedBy { it.key }.associate { it.key to normalize(it.value) }
                )
                is JsonArray -> {
                    val normalized = element.map { normalize(it) }
                    JsonArray(if (sortArrays) normalized.sortedBy { it.toString() } else normalized)
                }
                else -> element
            }
            normalize(JsonInstant.parseToJsonElement(raw)).toString()
        }.getOrDefault(raw)
    }

    /** 正文指纹：只含节点消息集合，不含选中分支位置 */
    fun contentFingerprint(conversation: Conversation): String {
        val sb = StringBuilder()
        sb.append("c|").append(conversation.id).append(';')
        conversation.messageNodes
            .sortedBy { it.id.toString() }
            .forEach { node ->
                sb.append(fingerprint(node)).append(';')
            }
        return sha256(sb.toString())
    }

    /** 分支选择指纹：单独追踪“当前选哪一条”，不再污染正文比对 */
    fun selectionFingerprint(conversation: Conversation): String {
        val sb = StringBuilder()
        sb.append("c|").append(conversation.id).append(';')
        conversation.messageNodes
            .sortedBy { it.id.toString() }
            .forEach { node ->
                sb.append(selectionFingerprint(node)).append(';')
            }
        return sha256(sb.toString())
    }

    /** 段落（节点）正文指纹：节点身份 + 消息集合，供段落级下钻比对 */
    fun fingerprint(node: MessageNode): String {
        val sb = StringBuilder()
        sb.append("n|").append(node.id).append(';')
        node.messages.sortedBy { it.id.toString() }.forEach { m ->
            sb.append(fingerprint(m)).append(';')
        }
        return sha256(sb.toString())
    }

    /**
     * 段落选择指纹：只编码「当前选中哪条分支」这一语义，不纳入 selectAt/selectDevice。
     *
     * 原因：selectAt 是各设备本地应用选择操作时写下的毫秒时间戳、selectDevice 是设备名，
     * 两端 LWW 元数据在收敛前必然不同。把它们算进指纹会让同一分支长期被判 SELECTION_DIFF，
     * 触发无意义的整节点重拉——这正是"明明一样却反复报选择不同"的根因。选择是否真不同，
     * 语义上只看 selectIndex；戳差异由 merge 的 LWW 裁决负责收敛，不作为差异判据。
     */
    fun selectionFingerprint(node: MessageNode): String = sha256(
        "s|${node.id}|${node.selectIndex}"
    )

    private fun sha256(text: String): String =
        FileSync.sha256(text.toByteArray(Charsets.UTF_8)).take(32)

    /**
     * 片段（消息）指纹：消息身份 + 时间 + 角色 + 正文 + 模型身份，供片段级下钻比对。
     *
     * 语义规范化（消除"正文一样却反复报内容不同"）：
     * - modelSnapshot 是整份模型配置快照，两端 provider 定义顺序、字段默认值表达可能不同，
     *   把它原始序列化进指纹会造成同一条消息永久 CONTENT_DIFF。改为 [canonicalJson] 规范化。
     * - modelId 是稳定的 Uuid，保留（模型身份属于消息语义，UI 靠它显示模型名）。
     * - finishedAt / usage / translation 等是本地生成完成时写的过程数据，一律不纳入：
     *   流式重建的两端这些字段几乎不可能逐字节相同，纳入即误判。
     */
    fun fingerprint(message: UIMessage): String {
        val sb = StringBuilder()
        sb.append("m|").append(message.id).append('|')
            .append(message.createdAt.toEpochMilli()).append('|')
            .append(message.role.name).append('|')
            .append(message.modelId?.toString().orEmpty()).append('|')
            .append(canonicalJson(message.modelSnapshot?.let { JsonInstant.encodeToString(it) }.orEmpty())).append('|')
            .append(fingerprintParts(message.parts))
        return FileSync.sha256(sb.toString().toByteArray()).take(32)
    }

    /**
     * 正文 parts 的指纹表示：图片 part（含 Tool.output 嵌套图片）只按「存在 + 数量」参与，
     * normalize 掉跨设备不可比的具体 url 与字节。原因：A 端本地图片是 content:// / file://，
     * B 端经同步后是 data:image/...;base64，两端字节因压缩也未必相同；若把原始 url 序列化进
     * 指纹，同一条带图消息（含 MCP/工具图片）会永远 CONTENT_DIFF（待处理差异清不掉），
     * 且对账会把 A 端 B 无法访问的 content:// 消息拉回来覆盖 B 端可用的 data URI。
     *
     * 这里不能按 url 前缀（local/data）区分：纯函数无 IO、拿不到本地图片 mime，只有统一
     * 成单一 token 才能让 A(local) 与 B(data) 指纹相等而收敛。区分不同图片内容由实时
     * 图片通道与对账 externalize 负责，不依赖指纹驱动全量拉取。其余 part 原样序列化。
     */
    private fun fingerprintParts(parts: List<UIMessagePart>): String =
        ToolImageSync.normalizePartsForFingerprint(parts)

    data class MergeResult(
        val conversation: Conversation,
        val changed: Boolean,
        val usedRemoteMeta: Boolean,
    )
}

/** 节点内最早消息时间（UTC 毫秒）；空节点取 0，排序时排最前 */
private fun MessageNode.minMessageTime(): Long =
    messages.minOfOrNull { it.createdAt.toEpochMilli() } ?: 0L

/** kotlinx LocalDateTime -> epoch milli（UTC），避免依赖系统时区导致两台设备指纹不一致 */
private fun LocalDateTime.toEpochMilli(): Long = toInstant(TimeZone.UTC).toEpochMilliseconds()
