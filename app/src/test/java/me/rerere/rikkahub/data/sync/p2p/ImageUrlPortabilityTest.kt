package me.rerere.rikkahub.data.sync.p2p

import kotlinx.datetime.LocalDateTime
import me.rerere.ai.core.MessageRole
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessagePart
import me.rerere.rikkahub.data.datastore.DEFAULT_ASSISTANT_ID
import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.model.MessageNode
import org.junit.Assert.assertEquals
import org.junit.Test
import kotlin.uuid.Uuid

/**
 * 回归测试：A 端用户消息图片是本地 content://，实时通道转成 data URI 推给 B；
 * 对账却把 content:// 原样带来。若合并/A消息级覆盖不去择优选 data，B 端图片
 * 会变成「占位在、放大透明」。这里验证择优规则对称收敛、且不动正文。
 */
class ImageUrlPortabilityTest {
    private val msgId = Uuid.parse("00000000-0000-0000-0000-000000000001")
    private val nodeId = Uuid.parse("10000000-0000-0000-0000-000000000001")
    private val convId = Uuid.parse("20000000-0000-0000-0000-000000000001")
    private val time = LocalDateTime.parse("2026-11-30T12:00:00")
    private val dataUri = "data:image/jpeg;base64,AAAA"
    private val contentUri = "content://media/external/images/42"

    private fun userMessage(vararg imageUrls: String): UIMessage = UIMessage(
        id = msgId,
        role = MessageRole.USER,
        parts = listOf(UIMessagePart.Text("看这张图")) + imageUrls.map { UIMessagePart.Image(it) },
        createdAt = time,
    )

    private fun conv(message: UIMessage): Conversation = Conversation(
        id = convId,
        assistantId = DEFAULT_ASSISTANT_ID,
        title = "标题",
        messageNodes = listOf(MessageNode(id = nodeId, messages = listOf(message), selectIndex = 0)),
    )

    @Test
    fun `data uri wins over content uri regardless of merge direction`() {
        val a = conv(userMessage(contentUri)) // A 端：本地 content uri
        val b = conv(userMessage(dataUri))    // B 端：实时同步来的 data uri

        val ab = ConversationMergeEngine.merge(a, b, "B", "A").conversation
        val ba = ConversationMergeEngine.merge(b, a, "A", "B").conversation

        val urlAB = (ab.messageNodes.single().messages.single().parts.filterIsInstance<UIMessagePart.Image>().single()).url
        val urlBA = (ba.messageNodes.single().messages.single().parts.filterIsInstance<UIMessagePart.Image>().single()).url
        assertEquals("对账合并后必须是可移植的 data uri", dataUri, urlAB)
        assertEquals("反向合并结果必须一致", dataUri, urlBA)
    }

    @Test
    fun `file uri is also downgraded in favor of data uri`() {
        val a = conv(userMessage("file:///storage/emulated/0/DCIM/x.jpg"))
        val b = conv(userMessage(dataUri))

        val merged = ConversationMergeEngine.merge(a, b, "B", "A").conversation
        val url = (merged.messageNodes.single().messages.single().parts.filterIsInstance<UIMessagePart.Image>().single()).url
        assertEquals(dataUri, url)
    }

    @Test
    fun `image selection does not alter the text body`() {
        val withContent = userMessage(contentUri)
        val withData = UIMessage(
            id = msgId,
            role = MessageRole.USER,
            parts = listOf(UIMessagePart.Text("不同的正文")) + listOf(UIMessagePart.Image(dataUri)),
            createdAt = time,
        )
        val merged = ConversationMergeEngine.mergeMessageImageUrls(withContent, withData)

        val text = merged.parts.filterIsInstance<UIMessagePart.Text>().single().text
        assertEquals("图片择优只换 url，正文沿用 base 版本", "看这张图", text)
        assertEquals(dataUri, merged.parts.filterIsInstance<UIMessagePart.Image>().single().url)
    }

    @Test
    fun `same portability keeps base url to stay deterministic`() {
        val a = conv(userMessage("https://example.com/a.jpg"))
        val b = conv(userMessage("https://example.com/b.jpg"))

        val ab = ConversationMergeEngine.merge(a, b, "B", "A").conversation
        val ba = ConversationMergeEngine.merge(b, a, "A", "B").conversation
        val urlAB = (ab.messageNodes.single().messages.single().parts.filterIsInstance<UIMessagePart.Image>().single()).url
        val urlBA = (ba.messageNodes.single().messages.single().parts.filterIsInstance<UIMessagePart.Image>().single()).url
        assertEquals("同级可移植性下两端仍须收敛", urlAB, urlBA)
    }

    @Test
    fun `multiple images are paired by order and each picks the portable url`() {
        val a = conv(userMessage(contentUri, "content://media/external/images/43"))
        val b = conv(userMessage(dataUri, "content://media/external/images/43"))

        val merged = ConversationMergeEngine.merge(a, b, "B", "A").conversation
        val urls = merged.messageNodes.single().messages.single().parts.filterIsInstance<UIMessagePart.Image>().map { it.url }
        assertEquals(dataUri, urls[0])
        assertEquals("content://media/external/images/43", urls[1])
    }
}
