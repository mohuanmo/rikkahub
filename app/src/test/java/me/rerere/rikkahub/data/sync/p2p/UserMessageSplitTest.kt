package me.rerere.rikkahub.data.sync.p2p

import kotlinx.datetime.LocalDateTime
import me.rerere.ai.core.MessageRole
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessagePart
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * 用户消息「正文与图片分离」回归测试。
 *
 * 背景：旧实现把几百 KB 的 base64 图片塞进 EVENT_USER.text，任一层失败都会让
 * 正文连同图片一起丢（用户消息整条消失）。修复后正文是独立小事件、图片是独立事件，
 * 两端按 messageId 幂等合并，任何一条先到/后到/重发都收敛到同一条完整消息。
 */
class UserMessageSplitTest {
    private val msgId = kotlin.uuid.Uuid.parse("00000000-0000-0000-0000-000000000001")
    private val created = LocalDateTime.parse("2026-12-02T12:00:00")

    private fun userMessage(vararg parts: UIMessagePart) = UIMessage(
        id = msgId,
        role = MessageRole.USER,
        parts = parts.toList(),
        createdAt = created,
    )

    private val textPart = UIMessagePart.Text("描述一下这张图片。")
    private val dataImage = UIMessagePart.Image("data:image/jpeg;base64,AAAA")
    private val contentImage = UIMessagePart.Image("content://media/external/images/42")

    @Test
    fun `正文事件与图片事件独立编码，互不依赖`() {
        val textWire = textPart.text // EVENT_USER 只带纯正文
        val imageWire = "UIMG:${dataImage.url}\n${textPart.text}" // EVENT_USER_IMAGE 带正文+图

        // 正文事件：纯正文，无图片前缀，体积小
        val textOnly = ConversationMergeEngine.fingerprint(userMessage(UIMessagePart.Text(textWire)))
        assertTrue("正文 wire 不应含图片前缀", !textWire.startsWith("UIMG:"))
        assertTrue("图片 wire 应能独立解析出图", imageWire.startsWith("UIMG:"))

        // 两条事件分别落地后合并 == 一次性带图落地
        val fromText = userMessage(UIMessagePart.Text(textWire))
        val fromImage = userMessage(UIMessagePart.Text(textWire), dataImage)
        val merged = ConversationMergeEngine.mergeUserMessageParts(fromText, fromImage)
        assertEquals("正文先到、图片后到必须补上图", 2, merged.parts.size)
        assertEquals(textPart.text, (merged.parts[0] as UIMessagePart.Text).text)
        assertEquals(dataImage.url, (merged.parts[1] as UIMessagePart.Image).url)
        assertTrue(textOnly.isNotBlank())
    }

    @Test
    fun `图片先到正文后到也不丢正文`() {
        val imageFirst = userMessage(UIMessagePart.Text(textPart.text), dataImage)
        val textLater = userMessage(UIMessagePart.Text(textPart.text))
        val merged = ConversationMergeEngine.mergeUserMessageParts(imageFirst, textLater)
        assertEquals(2, merged.parts.size)
        assertEquals(textPart.text, (merged.parts[0] as UIMessagePart.Text).text)
        assertEquals(dataImage.url, (merged.parts[1] as UIMessagePart.Image).url)
    }

    @Test
    fun `对账 content 图片与实时 data 图片相遇取 data，正文不丢`() {
        val reconciled = userMessage(UIMessagePart.Text(textPart.text), contentImage)
        val realtime = userMessage(UIMessagePart.Text(textPart.text), dataImage)
        val merged = ConversationMergeEngine.mergeUserMessageParts(reconciled, realtime)
        assertEquals(2, merged.parts.size)
        assertEquals("data URI 必须胜过 content://，否则图片透明", dataImage.url, (merged.parts[1] as UIMessagePart.Image).url)
        // 交换顺序结果一致 ⇒ 收敛
        val merged2 = ConversationMergeEngine.mergeUserMessageParts(realtime, reconciled)
        assertEquals(merged.parts, merged2.parts)
    }

    @Test
    fun `合并是对称的：两端以相反顺序合并得同一结果`() {
        val a = userMessage(UIMessagePart.Text(textPart.text))
        val b = userMessage(UIMessagePart.Text(textPart.text), dataImage)
        assertEquals(
            ConversationMergeEngine.mergeUserMessageParts(a, b).parts,
            ConversationMergeEngine.mergeUserMessageParts(b, a).parts,
        )
    }

    @Test
    fun `正文不同时取更完整者，图片取并集`() {
        val short = userMessage(UIMessagePart.Text("看"), dataImage)
        val full = userMessage(UIMessagePart.Text("看一下这张图"), dataImage)
        val merged = ConversationMergeEngine.mergeUserMessageParts(short, full)
        assertEquals("看一下这张图", (merged.parts[0] as UIMessagePart.Text).text)
        assertEquals(2, merged.parts.size)
    }

    @Test
    fun `EVENT_USER_IMAGE 事件类型独立存在`() {
        assertEquals("user_image", SyncPayloadCodec.EVENT_USER_IMAGE)
        assertEquals("user", SyncPayloadCodec.EVENT_USER)
    }
}
