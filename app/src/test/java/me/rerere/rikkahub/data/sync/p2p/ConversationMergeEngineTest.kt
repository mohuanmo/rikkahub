package me.rerere.rikkahub.data.sync.p2p

import kotlinx.datetime.LocalDateTime
import me.rerere.ai.core.MessageRole
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessagePart
import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.model.MessageNode
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.time.Instant
import kotlin.uuid.Uuid

class ConversationMergeEngineTest {
    private val convId = Uuid.parse("00000000-0000-0000-0000-000000000001")
    private val assistantId = Uuid.parse("00000000-0000-0000-0000-000000000002")
    private val node1 = Uuid.parse("00000000-0000-0000-0000-000000000011")
    private val node2 = Uuid.parse("00000000-0000-0000-0000-000000000012")
    private val m1 = Uuid.parse("00000000-0000-0000-0000-000000000021")
    private val m2 = Uuid.parse("00000000-0000-0000-0000-000000000022")
    private val m3 = Uuid.parse("00000000-0000-0000-0000-000000000023")

    @Test
    fun `node union is commutative and idempotent`() {
        val local = conversation(
            nodes = listOf(MessageNode(id = node1, messages = listOf(message(m1, "q1", 1), message(m2, "a1", 2)))),
            updatedAt = 1_000L,
            title = "same",
        )
        val remote = conversation(
            nodes = listOf(
                MessageNode(id = node1, messages = listOf(message(m1, "q1", 1), message(m2, "a1", 2))),
                MessageNode(id = node2, messages = listOf(message(m3, "a2", 3))),
            ),
            updatedAt = 1_000L,
            title = "same",
        )

        val lr = ConversationMergeEngine.merge(local, remote, "dev-A", "dev-B")
        val rl = ConversationMergeEngine.merge(remote, local, "dev-B", "dev-A")

        assertEquals(2, lr.conversation.messageNodes.size)
        assertTrue(lr.conversation.messageNodes.any { it.id == node2 })
        assertEquals(
            ConversationMergeEngine.fingerprint(lr.conversation),
            ConversationMergeEngine.fingerprint(rl.conversation),
        )

        val again = ConversationMergeEngine.merge(lr.conversation, remote, "dev-A", "dev-B")
        assertEquals(
            ConversationMergeEngine.fingerprint(lr.conversation),
            ConversationMergeEngine.fingerprint(again.conversation),
        )
    }

    @Test
    fun `same message id resolves by created time on both directions`() {
        val local = conversation(
            nodes = listOf(MessageNode(id = node1, messages = listOf(message(m1, "old", 1)))),
            updatedAt = 1_000L,
        )
        val remote = conversation(
            nodes = listOf(MessageNode(id = node1, messages = listOf(message(m1, "new", 5)))),
            updatedAt = 1_000L,
        )

        val lr = ConversationMergeEngine.merge(local, remote, "dev-A", "dev-B")
        val rl = ConversationMergeEngine.merge(remote, local, "dev-B", "dev-A")

        assertEquals("new", lr.conversation.messageNodes.single().messages.single().toText())
        assertEquals("new", rl.conversation.messageNodes.single().messages.single().toText())
    }

    @Test
    fun `tie break by device name is deterministic on both devices`() {
        val local = conversation(
            nodes = listOf(MessageNode(id = node1, messages = listOf(message(m1, "A版", 1)))),
            updatedAt = 1_000L,
            title = "A标题",
        )
        val remote = conversation(
            nodes = listOf(MessageNode(id = node1, messages = listOf(message(m1, "B版", 1)))),
            updatedAt = 1_000L,
            title = "B标题",
        )

        val lr = ConversationMergeEngine.merge(local, remote, "dev-A", "dev-B")
        val rl = ConversationMergeEngine.merge(remote, local, "dev-B", "dev-A")

        assertEquals("A版", lr.conversation.messageNodes.single().messages.single().toText())
        assertEquals("A版", rl.conversation.messageNodes.single().messages.single().toText())
        assertEquals(
            ConversationMergeEngine.fingerprint(lr.conversation),
            ConversationMergeEngine.fingerprint(rl.conversation),
        )
    }

    @Test
    fun `fingerprint covers message text`() {
        val first = conversation(
            nodes = listOf(MessageNode(id = node1, messages = listOf(message(m1, "same", 1)))),
            updatedAt = 1_000L,
        )
        val copy = conversation(
            nodes = listOf(MessageNode(id = node1, messages = listOf(message(m1, "same", 1)))),
            updatedAt = 1_000L,
        )
        val changed = conversation(
            nodes = listOf(MessageNode(id = node1, messages = listOf(message(m1, "changed", 1)))),
            updatedAt = 1_000L,
        )

        assertEquals(ConversationMergeEngine.fingerprint(first), ConversationMergeEngine.fingerprint(copy))
        assertNotEquals(ConversationMergeEngine.fingerprint(first), ConversationMergeEngine.fingerprint(changed))
    }

    @Test
    fun `finished original beats provisional stream message`() {
        val provisional = message(m1, "stream-preview", 1)
        val finished = message(m1, "final-original", 1).copy(
            role = MessageRole.ASSISTANT,
            finishedAt = LocalDateTime(2026, 1, 1, 0, 0, 9),
        )
        val local = conversation(
            nodes = listOf(MessageNode(id = node1, messages = listOf(provisional))),
            updatedAt = 1_000L,
        )
        val remote = conversation(
            nodes = listOf(MessageNode(id = node1, messages = listOf(finished))),
            updatedAt = 1_000L,
        )

        val lr = ConversationMergeEngine.merge(local, remote, "dev-A", "dev-B")
        val rl = ConversationMergeEngine.merge(remote, local, "dev-B", "dev-A")

        assertEquals("final-original", lr.conversation.messageNodes.single().messages.single().toText())
        assertEquals("final-original", rl.conversation.messageNodes.single().messages.single().toText())
    }

    @Test
    fun `normalize repairs late user node order without changing fingerprint`() {
        val userNode = MessageNode(
            id = node1,
            messages = listOf(message(m1, "你好", 1, MessageRole.USER)),
        )
        val assistantNode = MessageNode(
            id = node2,
            messages = listOf(message(m2, "你好呀！今天想聊点啥？", 2, MessageRole.ASSISTANT)),
        )
        // B 端先收到助手 token、后补到用户问题时，节点列表就是这种顺序。
        val broken = conversation(
            nodes = listOf(assistantNode, userNode),
            updatedAt = 1_000L,
        )

        val normalized = ConversationMergeEngine.normalize(broken)!!

        assertEquals(
            listOf("你好", "你好呀！今天想聊点啥？"),
            normalized.currentMessages.map { it.toText() },
        )
        // 指纹按 node id 规范化，顺序错误本身不可见：这正是差异对账修不了它的原因。
        assertEquals(ConversationMergeEngine.fingerprint(broken), ConversationMergeEngine.fingerprint(normalized))
        assertEquals(null, ConversationMergeEngine.normalize(normalized))
    }

    private fun message(
        id: Uuid,
        text: String,
        second: Int,
        role: MessageRole = MessageRole.USER,
    ) = UIMessage(
        id = id,
        role = role,
        parts = listOf(UIMessagePart.Text(text)),
        createdAt = LocalDateTime(2026, 1, 1, 0, 0, second),
    )

    private fun conversation(
        nodes: List<MessageNode>,
        updatedAt: Long,
        title: String = "chat",
    ) = Conversation(
        id = convId,
        assistantId = assistantId,
        title = title,
        messageNodes = nodes,
        createAt = Instant.ofEpochMilli(500L),
        updateAt = Instant.ofEpochMilli(updatedAt),
    )
}
