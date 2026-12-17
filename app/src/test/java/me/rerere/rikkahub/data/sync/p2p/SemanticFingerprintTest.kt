package me.rerere.rikkahub.data.sync.p2p

import kotlinx.datetime.LocalDateTime
import me.rerere.ai.core.MessageRole
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessagePart
import me.rerere.rikkahub.data.datastore.DEFAULT_ASSISTANT_ID
import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.model.ConversationConfig
import me.rerere.rikkahub.data.model.MessageNode
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotEquals
import org.junit.Test
import kotlin.uuid.Uuid

/**
 * 语义指纹回归：验证「看起来不同、语义相同」的对话不再被误判为差异。
 * 用户反复反馈"内容相同却提示内容不同/元数据不同"，根因是序列化字节比对。
 */
class SemanticFingerprintTest {
    private val convId = Uuid.parse("00000000-0000-0000-0000-000000000001")
    private val nodeId = Uuid.parse("00000000-0000-0000-0000-000000000011")
    private val skillA = "skill-a"
    private val skillB = "skill-b"

    @Test
    fun `JSON 对象字段顺序不同规范化后相等`() {
        assertEquals(
            ConversationMergeEngine.canonicalJson("""{"b":2,"a":1}"""),
            ConversationMergeEngine.canonicalJson("""{"a":1,"b":2}"""),
        )
    }

    @Test
    fun `集合元素顺序不同但语义相同的 config 元数据指纹相等`() {
        // enabledSkills 是 Set，两端序列化出的数组顺序可能不同
        val a = conversation(
            config = ConversationConfig(enabledSkills = setOf(skillA, skillB)),
        )
        val b = conversation(
            config = ConversationConfig(enabledSkills = setOf(skillB, skillA)),
        )
        assertEquals(
            "集合顺序不该造成元数据差异",
            ConversationMergeEngine.metadataFingerprint(a),
            ConversationMergeEngine.metadataFingerprint(b),
        )
    }

    @Test
    fun `selectAt 与 selectDevice 不同但选择相同的节点选择指纹相等`() {
        val nodeA = MessageNode(
            id = nodeId,
            messages = listOf(msg()),
            selectIndex = 0,
            selectAt = 100L,
            selectDevice = "手机A",
        )
        val nodeB = nodeA.copy(selectAt = 999L, selectDevice = "平板B")
        assertEquals(
            "LWW 戳不该造成选择差异",
            ConversationMergeEngine.selectionFingerprint(nodeA),
            ConversationMergeEngine.selectionFingerprint(nodeB),
        )
        // 真正切到另一个分支仍必须被检出
        assertNotEquals(
            ConversationMergeEngine.selectionFingerprint(nodeA),
            ConversationMergeEngine.selectionFingerprint(nodeA.copy(selectIndex = 1)),
        )
    }

    @Test
    fun `正文相同但模型快照序列化字段顺序不同内容指纹相等`() {
        // 用 canonicalJson 直接验证快照规范化：字段顺序不同 → 相同
        val snapshot1 = """{"name":"deepseek","id":"00000000-0000-0000-0000-000000000099"}"""
        val snapshot2 = """{"id":"00000000-0000-0000-0000-000000000099","name":"deepseek"}"""
        assertEquals(
            ConversationMergeEngine.canonicalJson(snapshot1),
            ConversationMergeEngine.canonicalJson(snapshot2),
        )
    }

    @Test
    fun `正文真正不同的消息指纹必须不同`() {
        assertNotEquals(
            ConversationMergeEngine.fingerprint(msg("原文")),
            ConversationMergeEngine.fingerprint(msg("改过的原文")),
        )
    }

    private fun msg(text: String = "你好") = UIMessage(
        id = Uuid.parse("00000000-0000-0000-0000-000000000021"),
        role = MessageRole.USER,
        parts = listOf(UIMessagePart.Text(text)),
        createdAt = LocalDateTime(2026, 1, 1, 0, 0, 1),
    )

    private fun conversation(config: ConversationConfig) = Conversation(
        id = convId,
        assistantId = DEFAULT_ASSISTANT_ID,
        title = "chat",
        messageNodes = emptyList(),
        createAt = java.time.Instant.ofEpochMilli(500L),
        updateAt = java.time.Instant.ofEpochMilli(1000L),
        config = config,
    )
}
