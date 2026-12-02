package me.rerere.rikkahub.data.sync.p2p

import kotlinx.datetime.LocalDateTime
import me.rerere.ai.core.MessageRole
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessagePart
import me.rerere.rikkahub.data.datastore.DEFAULT_ASSISTANT_ID
import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.model.MessageNode
import me.rerere.rikkahub.utils.JsonInstant
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import kotlin.uuid.Uuid

/**
 * 验证双设备同步里最容易互相覆盖的两类状态：
 * - 标题不是“谁后发谁赢”，而是按 (titleAt, titleDevice) LWW 收敛；
 * - 分支内容全量并集保留，选中分支按 (selectAt, selectDevice) LWW 收敛，
 *   且“仅选择不同”不会再被算作正文差异。
 */
class BranchAndTitleLwwTest {
    private fun msg(id: String, text: String, time: String = "2026-11-30T12:00:00"): UIMessage = UIMessage(
        id = Uuid.parse(id),
        role = MessageRole.ASSISTANT,
        parts = listOf(UIMessagePart.Text(text)),
        createdAt = LocalDateTime.parse(time),
    )

    private fun conv(
        title: String,
        titleAt: Long = 0L,
        titleDevice: String = "",
        messages: List<UIMessage>,
        selectIndex: Int = 0,
        selectAt: Long = 0L,
        selectDevice: String = "",
    ): Conversation {
        val nodeId = Uuid.parse("10000000-0000-0000-0000-000000000001")
        return Conversation(
            id = Uuid.parse("20000000-0000-0000-0000-000000000001"),
            assistantId = DEFAULT_ASSISTANT_ID,
            title = title,
            titleAt = titleAt,
            titleDevice = titleDevice,
            messageNodes = listOf(
                MessageNode(
                    id = nodeId,
                    messages = messages,
                    selectIndex = selectIndex,
                    selectAt = selectAt,
                    selectDevice = selectDevice,
                )
            ),
        )
    }

    @Test
    fun `title uses explicit LWW stamp and converges from both directions`() {
        val a = conv("标题A(旁白)", 100L, "A", messages = listOf(msg("00000000-0000-0000-0000-000000000001", "A")))
        val b = conv("标题B", 200L, "B", messages = a.messageNodes.single().messages)

        val ab = ConversationMergeEngine.merge(a, b, "B", "A").conversation
        val ba = ConversationMergeEngine.merge(b, a, "A", "B").conversation

        assertEquals("标题B", ab.title)
        assertEquals(200L, ab.titleAt)
        assertEquals("B", ab.titleDevice)
        assertEquals(ab.title, ba.title)
        assertEquals(ab.titleAt, ba.titleAt)
        assertEquals(ab.titleDevice, ba.titleDevice)
    }

    @Test
    fun `selection only difference is not a content difference`() {
        val messages = listOf(
            msg("00000000-0000-0000-0000-000000000001", "分支1"),
            msg("00000000-0000-0000-0000-000000000002", "分支2"),
        )
        val a = conv("标题", messages = messages, selectIndex = 0, selectAt = 100L, selectDevice = "A")
        val b = conv("标题", messages = messages, selectIndex = 1, selectAt = 200L, selectDevice = "B")

        assertNotEquals(ConversationMergeEngine.fingerprint(a), ConversationMergeEngine.fingerprint(b))
        assertEquals(
            "正文相同就必须是同一个 contentFingerprint",
            ConversationMergeEngine.contentFingerprint(a),
            ConversationMergeEngine.contentFingerprint(b),
        )
        assertNotEquals(
            ConversationMergeEngine.selectionFingerprint(a),
            ConversationMergeEngine.selectionFingerprint(b),
        )

        val ab = ConversationMergeEngine.merge(a, b, "B", "A").conversation
        val ba = ConversationMergeEngine.merge(b, a, "A", "B").conversation
        assertEquals(1, ab.messageNodes.single().selectIndex)
        assertEquals(200L, ab.messageNodes.single().selectAt)
        assertEquals("B", ab.messageNodes.single().selectDevice)
        assertEquals(ab.messageNodes.single().selectIndex, ba.messageNodes.single().selectIndex)
        assertEquals(ab.messageNodes.single().selectAt, ba.messageNodes.single().selectAt)
    }

    @Test
    fun `all branches are unioned and never overwritten`() {
        val m1 = msg("00000000-0000-0000-0000-000000000001", "分支1")
        val m2 = msg("00000000-0000-0000-0000-000000000002", "分支2")
        val m3 = msg("00000000-0000-0000-0000-000000000003", "分支3")
        val a = conv("标题", messages = listOf(m1, m2), selectIndex = 0, selectAt = 100L, selectDevice = "A")
        val b = conv("标题", messages = listOf(m1, m2, m3), selectIndex = 2, selectAt = 200L, selectDevice = "B")

        val merged = ConversationMergeEngine.merge(a, b, "B", "A").conversation.messageNodes.single()

        assertEquals("三条分支都必须保留", 3, merged.messages.size)
        assertTrue(merged.messages.any { it.id == m1.id })
        assertTrue(merged.messages.any { it.id == m2.id })
        assertTrue(merged.messages.any { it.id == m3.id })
        assertEquals(2, merged.selectIndex)
    }

    @Test
    fun `branch control event round trips with stamp`() {
        val wire = SyncPayloadCodec.encodeBranchText(
            nodeId = "10000000-0000-0000-0000-000000000001",
            selectIndex = 3,
            ts = 123456L,
            device = "平板A",
        )
        val decoded = SyncPayloadCodec.decodeBranchText(wire)!!

        assertEquals(3, decoded.selectIndex)
        assertEquals(123456L, decoded.ts)
        assertEquals("平板A", decoded.device)
        assertEquals("10000000-0000-0000-0000-000000000001", decoded.nodeId)
    }

    @Test
    fun `title stamp survives json envelope`() {
        val stamped = SyncPayloadCodec.encodeStampText(999L, "设备B", "标题|含分隔符\n以及换行")
        val decoded = SyncPayloadCodec.decodeStampText(stamped)!!

        assertEquals(999L, decoded.ts)
        assertEquals("设备B", decoded.device)
        assertEquals("标题|含分隔符\n以及换行", decoded.text)
    }
}
