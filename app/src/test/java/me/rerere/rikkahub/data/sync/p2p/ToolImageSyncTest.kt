package me.rerere.rikkahub.data.sync.p2p

import kotlinx.datetime.LocalDateTime
import me.rerere.ai.core.MessageRole
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessagePart
import me.rerere.rikkahub.data.datastore.DEFAULT_ASSISTANT_ID
import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.model.MessageNode
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import kotlin.uuid.Uuid

/**
 * 工具 / MCP 输出图片跨设备同步回归测试。
 *
 * 场景：McpManager 把 MCP 图片保存为本地 file:// URI，放进 UIMessagePart.Tool.output。
 * 对账若原样传输 file://，对端显示空白；若把 url 序列化进指纹，两端 file:// 与
 * data: 会永久 CONTENT_DIFF。这里验证收集、externalize、指纹收敛与合并收敛。
 */
class ToolImageSyncTest {
    private val msgId = Uuid.parse("00000000-0000-0000-0000-000000000001")
    private val nodeId = Uuid.parse("10000000-0000-0000-0000-000000000001")
    private val convId = Uuid.parse("20000000-0000-0000-0000-000000000001")
    private val time = LocalDateTime.parse("2026-12-20T12:00:00")
    private val fileUri = "file:///storage/emulated/0/Android/data/app/mcp_image.png"
    private val contentUri = "content://media/external/images/42"
    private val dataUri = "data:image/png;base64,iVBORw0KGgo="

    private fun assistantMessage(vararg parts: UIMessagePart): UIMessage = UIMessage(
        id = msgId,
        role = MessageRole.ASSISTANT,
        parts = parts.toList(),
        createdAt = time,
        finishedAt = time,
    )

    private fun toolPart(vararg output: UIMessagePart, name: String = "mcp_image") =
        UIMessagePart.Tool(
            toolCallId = "call-1",
            toolName = name,
            input = "{}",
            output = output.toList(),
        )

    private fun conv(message: UIMessage): Conversation = Conversation(
        id = convId,
        assistantId = DEFAULT_ASSISTANT_ID,
        title = "MCP 图片",
        messageNodes = listOf(MessageNode(id = nodeId, messages = listOf(message), selectIndex = 0)),
    )

    private val resolver = ToolImageSync.ImageUrlResolver { url ->
        if (url == fileUri || url == contentUri) dataUri else null
    }

    @Test
    fun `collect local image urls recursively including nested tool output`() {
        val msg = assistantMessage(
            UIMessagePart.Text("结果"),
            toolPart(
                UIMessagePart.Image(fileUri),
                toolPart(UIMessagePart.Image(contentUri), name = "nested"),
                UIMessagePart.Image("https://example.com/remote.png"),
            ),
        )
        assertEquals(listOf(fileUri, contentUri), ToolImageSync.collectLocalImageUrls(msg.parts))
    }

    @Test
    fun `externalize replaces local tool image urls with data uri and keeps other fields`() {
        val msg = assistantMessage(
            UIMessagePart.Text("结果"),
            toolPart(UIMessagePart.Image(fileUri)),
        )
        val out = ToolImageSync.externalizeParts(msg.parts, resolver)
        val tool = out.filterIsInstance<UIMessagePart.Tool>().single()
        assertEquals("结果", out.filterIsInstance<UIMessagePart.Text>().single().text)
        assertEquals("call-1", tool.toolCallId)
        assertEquals("mcp_image", tool.toolName)
        assertEquals(dataUri, tool.output.filterIsInstance<UIMessagePart.Image>().single().url)
        assertTrue(ToolImageSync.collectLocalImageUrls(out).isEmpty())
    }

    @Test
    fun `fingerprint converges between local file uri and peer data uri`() {
        val a = assistantMessage(UIMessagePart.Text("结果"), toolPart(UIMessagePart.Image(fileUri)))
        val b = assistantMessage(UIMessagePart.Text("结果"), toolPart(UIMessagePart.Image(dataUri)))
        assertEquals(
            "两端 tool 图片 url 不同但语义一致，指纹必须相等",
            ConversationMergeEngine.fingerprint(a),
            ConversationMergeEngine.fingerprint(b),
        )
    }

    @Test
    fun `fingerprint distinguishes different tool output text and image count`() {
        val base = assistantMessage(UIMessagePart.Text("结果"), toolPart(UIMessagePart.Image(fileUri)))
        val differentText = assistantMessage(UIMessagePart.Text("结果"), toolPart(UIMessagePart.Text("其他"), UIMessagePart.Image(fileUri)))
        val twoImages = assistantMessage(UIMessagePart.Text("结果"), toolPart(UIMessagePart.Image(fileUri), UIMessagePart.Image(fileUri)))
        assertNotEquals(ConversationMergeEngine.fingerprint(base), ConversationMergeEngine.fingerprint(differentText))
        assertNotEquals(ConversationMergeEngine.fingerprint(base), ConversationMergeEngine.fingerprint(twoImages))
    }

    @Test
    fun `mergeNestedToolImages prefers data uri symmetrically without touching text`() {
        val a = assistantMessage(UIMessagePart.Text("结果"), toolPart(UIMessagePart.Image(fileUri)))
        val b = assistantMessage(UIMessagePart.Text("结果"), toolPart(UIMessagePart.Image(dataUri)))

        val ab = ToolImageSync.mergeNestedToolImages(a, b)
        val ba = ToolImageSync.mergeNestedToolImages(b, a)
        val urlAB = ab.parts.filterIsInstance<UIMessagePart.Tool>().single()
            .output.filterIsInstance<UIMessagePart.Image>().single().url
        val urlBA = ba.parts.filterIsInstance<UIMessagePart.Tool>().single()
            .output.filterIsInstance<UIMessagePart.Image>().single().url
        assertEquals(dataUri, urlAB)
        assertEquals("反向合并必须一致", dataUri, urlBA)
        assertEquals("结果", ab.parts.filterIsInstance<UIMessagePart.Text>().single().text)
    }

    @Test
    fun `conversation merge keeps portable tool image and stops content diff`() {
        val a = conv(assistantMessage(UIMessagePart.Text("结果"), toolPart(UIMessagePart.Image(fileUri))))
        val b = conv(assistantMessage(UIMessagePart.Text("结果"), toolPart(UIMessagePart.Image(dataUri))))

        val ab = ConversationMergeEngine.merge(a, b, "B", "A").conversation
        val ba = ConversationMergeEngine.merge(b, a, "A", "B").conversation

        fun toolUrl(c: Conversation) = c.messageNodes.single().messages.single()
            .parts.filterIsInstance<UIMessagePart.Tool>().single()
            .output.filterIsInstance<UIMessagePart.Image>().single().url
        assertEquals(dataUri, toolUrl(ab))
        assertEquals("反向合并也必须收敛到 data uri", dataUri, toolUrl(ba))
        assertEquals("合并后正文指纹必须相等，不再反复 CONTENT_DIFF",
            ConversationMergeEngine.contentFingerprint(ab),
            ConversationMergeEngine.contentFingerprint(ba))
        assertEquals("合并前两端指纹已归一化，也不应报 CONTENT_DIFF",
            ConversationMergeEngine.contentFingerprint(a),
            ConversationMergeEngine.contentFingerprint(b))
    }
}
