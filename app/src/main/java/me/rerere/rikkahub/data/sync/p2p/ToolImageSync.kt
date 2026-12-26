package me.rerere.rikkahub.data.sync.p2p

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessagePart
import me.rerere.rikkahub.utils.JsonInstant

/**
 * 工具 / MCP 输出图片的跨设备同步（纯函数，无 IO，便于单测）。
 *
 * 背景：McpManager.convertImageContentToFilePart、PhoneUseTool、WorkspaceTools 等
 * 把图片保存为本地 file:// URI，放进 UIMessagePart.Tool.output。整条消息通过
 * 对账 JSON 传给对端时，file:// 在对端无法访问（占位在但透明）；若把原始 url
 * 序列化进指纹，两端 file:// 与 data: 还会永久 CONTENT_DIFF。
 *
 * 本对象提供四件事：
 * 1. [collectLocalImageUrls] 递归找出需要可移植化的本地图片 url；
 * 2. [externalizeParts] 在序列化前把本地图片转成 data: URI（由 Android 侧 resolver 完成 IO）；
 * 3. [normalizePartsForFingerprint] 递归归一化嵌套图片 url，让两端指纹收敛；
 * 4. [mergeNestedToolImages] 同 id 消息合并时递归按 url 可移植性择优，规则与
 *    local/remote 身份无关 ⇒ 两端收敛、不震荡。
 */
object ToolImageSync {
    /** 本地 url -> 可移植 data URI；无法读取时返回 null（保留原 url） */
    fun interface ImageUrlResolver {
        fun resolve(url: String): String?
    }

    fun isLocalImageUrl(url: String): Boolean =
        url.startsWith("content://") || url.startsWith("file://")

    /** 递归收集顶层与 Tool.output（含多层嵌套）中的本地图片 url */
    fun collectLocalImageUrls(parts: List<UIMessagePart>): List<String> = buildList {
        parts.forEach { part ->
            when (part) {
                is UIMessagePart.Image -> if (isLocalImageUrl(part.url)) add(part.url)
                is UIMessagePart.Tool -> addAll(collectLocalImageUrls(part.output))
                else -> Unit
            }
        }
    }

    /** 递归把本地图片 url 换成可移植 data URI；解析失败则保留原值 */
    fun externalizeParts(
        parts: List<UIMessagePart>,
        resolver: ImageUrlResolver,
    ): List<UIMessagePart> = parts.map { part ->
        when (part) {
            is UIMessagePart.Image -> {
                if (isLocalImageUrl(part.url)) {
                    val portable = runCatching { resolver.resolve(part.url) }.getOrNull()
                    if (portable != null) part.copy(url = portable) else part
                } else part
            }
            is UIMessagePart.Tool -> part.copy(output = externalizeParts(part.output, resolver))
            else -> part
        }
    }

    /**
     * 递归归一化 parts 的指纹表示：
     * - 所有 Image（含 Tool.output 内）url 归一化为 "image" token，只保留存在与数量；
     * - Tool 保留全部字段，仅把 output 递归归一化；
     * - 其余 part 按原序列化输出。
     * 这样 A 端 file:// 与 B 端 data: 指纹相等而收敛，避免无意义 CONTENT_DIFF。
     */
    fun normalizePartsForFingerprint(parts: List<UIMessagePart>): String = buildString {
        parts.forEachIndexed { index, part ->
            append(index).append(':')
            append(normalizeElement(part).toString())
            append(';')
        }
    }

    private fun normalizeElement(part: UIMessagePart): JsonElement = when (part) {
        is UIMessagePart.Image -> JsonPrimitive("image")
        is UIMessagePart.Tool -> {
            val obj = JsonInstant.encodeToJsonElement(UIMessagePart.serializer(), part).jsonObject
            JsonObject(obj.toMap() + ("output" to JsonArray(part.output.map { normalizeElement(it) })))
        }
        else -> JsonInstant.encodeToJsonElement(UIMessagePart.serializer(), part)
    }

    /**
     * 同 id 消息合并：递归把 Tool.output 中的嵌套图片 url 按可移植性择优。
     * 规则与 local/remote 身份无关，两端对同一对消息必得同一结果 ⇒ 收敛不震荡。
     * 只替换图片 url，不新增/改写 Tool part，避免改动正文与工具语义。
     */
    fun mergeNestedToolImages(base: UIMessage, other: UIMessage): UIMessage {
        val otherTools = other.parts.filterIsInstance<UIMessagePart.Tool>()
            .associateBy { it.toolCallId }
        var changed = false
        val newParts = base.parts.map { part ->
            if (part is UIMessagePart.Tool) {
                val o = otherTools[part.toolCallId]
                if (o != null) {
                    val merged = mergeImageUrls(part.output, o.output)
                    if (merged != part.output) {
                        changed = true
                        part.copy(output = merged)
                    } else part
                } else part
            } else part
        }
        return if (changed) base.copy(parts = newParts) else base
    }

    private fun mergeImageUrls(
        base: List<UIMessagePart>,
        other: List<UIMessagePart>,
    ): List<UIMessagePart> {
        val baseImages = base.mapIndexedNotNull { i, p -> if (p is UIMessagePart.Image) i to p else null }
        val otherImages = other.mapIndexedNotNull { i, p -> if (p is UIMessagePart.Image) i to p else null }
        val n = minOf(baseImages.size, otherImages.size)
        if (n == 0) return base
        var replaced = false
        val newParts = base.toMutableList()
        for (i in 0 until n) {
            val (bi, bp) = baseImages[i]
            val (_, op) = otherImages[i]
            if (ConversationMergeEngine.imageUrlPortability(op.url) >
                ConversationMergeEngine.imageUrlPortability(bp.url)
            ) {
                newParts[bi] = bp.copy(url = op.url)
                replaced = true
            }
        }
        return if (replaced) newParts else base
    }
}
