package me.rerere.rikkahub.data.sync.p2p

import kotlinx.datetime.LocalDateTime
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import me.rerere.ai.core.MessageRole
import me.rerere.ai.core.TokenUsage
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessagePart
import me.rerere.rikkahub.data.datastore.DEFAULT_ASSISTANT_ID
import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.model.ConversationConfig
import me.rerere.rikkahub.data.model.MessageNode
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import kotlin.uuid.Uuid

/**
 * SCU-Sync 静态测试：规范化确定性、语义白名单、单一内容判定、分支正交、历史版本回归。
 */
class SemanticCanonicalTest {
    private val convId = Uuid.parse("00000000-0000-0000-0000-000000000001")
    private val nodeId = Uuid.parse("00000000-0000-0000-0000-000000000011")
    private val msgId = Uuid.parse("00000000-0000-0000-0000-000000000021")

    @Test
    fun `JCS 规范化对象 key 顺序无关`() {
        assertEquals(
            SemanticCanonical.canonicalJson("""{"b":2,"a":{"d":4,"c":3}}"""),
            SemanticCanonical.canonicalJson("""{"a":{"c":3,"d":4},"b":2}"""),
        )
        assertEquals(
            SemanticCanonical.canonicalJson("""{"x":1,"y":2}""", sortArrays = true),
            SemanticCanonical.canonicalJson("""{"y":2,"x":1}""", sortArrays = true),
        )
    }

    @Test
    fun `历史版本 bug 回归 - Tool 起止时间与 metadata 顺序不得造成内容不同`() {
        val toolA = UIMessagePart.Tool(
            toolCallId = "call-1",
            toolName = "mcp_fetch",
            input = """{"url":"https://a.com","limit":3}""",
            output = listOf(UIMessagePart.Image("file:///sdcard/mcp_image.png")),
            metadata = kotlinx.serialization.json.JsonObject(
                mapOf("b" to JsonPrimitive(2), "a" to JsonPrimitive(1))
            ),
            startedAt = kotlin.time.Instant.parse("2026-12-01T10:00:00Z"),
            finishedAt = kotlin.time.Instant.parse("2026-12-01T10:00:02Z"),
        )
        val toolB = toolA.copy(
            input = """{"limit":3,"url":"https://a.com"}""",
            output = listOf(UIMessagePart.Image("data:image/png;base64,AAAA")),
            metadata = kotlinx.serialization.json.JsonObject(
                mapOf("a" to JsonPrimitive(1), "b" to JsonPrimitive(2))
            ),
            startedAt = kotlin.time.Instant.parse("2026-12-01T11:22:33Z"),
            finishedAt = kotlin.time.Instant.parse("2026-12-01T11:22:40Z"),
        )
        val a = msg(listOf(UIMessagePart.Text("结果"), toolA))
        val b = msg(listOf(UIMessagePart.Text("结果"), toolB))

        // 旧算法会因 startedAt/finishedAt + metadata key 顺序 + input 字段顺序误判
        assertNotEquals(
            "旧算法确实会误判（回归前提）",
            ToolImageSync.normalizePartsForFingerprint(a.parts),
            ToolImageSync.normalizePartsForFingerprint(b.parts),
        )
        val resolver = MediaTokenResolver { url ->
            if (url == "file:///sdcard/mcp_image.png") "data:image/png;base64,AAAA" else url
        }
        assertEquals(
            "新算法在内容 resolver 下必须收敛为单一内容",
            SemanticCanonical.messageHash(a, resolver),
            SemanticCanonical.messageHash(b, resolver),
        )
    }

    @Test
    fun `历史版本 bug 回归 - Reasoning 时间戳与过程字段不得造成内容不同`() {
        val reasoningA = UIMessagePart.Reasoning(
            reasoning = "思考过程",
            createdAt = kotlin.time.Instant.parse("2026-12-01T10:00:00Z"),
            finishedAt = kotlin.time.Instant.parse("2026-12-01T10:00:01Z"),
        )
        val reasoningB = reasoningA.copy(
            createdAt = kotlin.time.Instant.parse("2026-12-01T12:00:00Z"),
            finishedAt = kotlin.time.Instant.parse("2026-12-01T12:00:09Z"),
        )
        val a = msg(listOf(reasoningA, UIMessagePart.Text("答案"))).copy(
            finishedAt = LocalDateTime(2026, 12, 1, 10, 0, 2),
            usage = TokenUsage(10, 20),
            generationTimeMs = 1234L,
            stepCount = 2,
            translation = "answer",
        )
        val b = msg(listOf(reasoningB, UIMessagePart.Text("答案"))).copy(
            finishedAt = LocalDateTime(2026, 12, 1, 12, 0, 10),
            usage = TokenUsage(99, 88),
            generationTimeMs = 9999L,
            stepCount = 7,
            translation = null,
        )
        assertNotEquals("旧算法确实会误判（回归前提）", ConversationMergeEngine.fingerprint(a), ConversationMergeEngine.fingerprint(b))
        assertEquals("新算法必须收敛", SemanticCanonical.messageHash(a), SemanticCanonical.messageHash(b))
    }

    @Test
    fun `parts 重排与图片 url 差异不造成内容不同`() {
        val a = msg(listOf(UIMessagePart.Text("你好"), UIMessagePart.Image("content://media/1")))
        val b = msg(listOf(UIMessagePart.Image("data:image/jpeg;base64,/9j/4AA="), UIMessagePart.Text("你好")))
        val resolver = MediaTokenResolver { url ->
            if (url == "content://media/1") "data:image/jpeg;base64,/9j/4AA=" else url
        }
        assertEquals(SemanticCanonical.messageHash(a, resolver), SemanticCanonical.messageHash(b, resolver))
    }

    @Test
    fun `真正正文不同必须检出`() {
        assertNotEquals(
            SemanticCanonical.messageHash(msg(listOf(UIMessagePart.Text("原文")))),
            SemanticCanonical.messageHash(msg(listOf(UIMessagePart.Text("改过的原文")))),
        )
        assertNotEquals(
            SemanticCanonical.messageHash(msg(listOf(UIMessagePart.Text("A"), UIMessagePart.Image("file:///1")))),
            SemanticCanonical.messageHash(msg(listOf(UIMessagePart.Text("A"), UIMessagePart.Image("file:///1"), UIMessagePart.Image("file:///2")))),
        )
    }

    @Test
    fun `单一内容判定四象限 S1 到 S4`() {
        val h1 = "aaaa"
        val h2 = "bbbb"
        assertEquals(
            SemanticCanonical.IdentityVerdict.SINGLE_CONTENT,
            SemanticCanonical.classifyIdentity("id-1", h1, "id-1", h1),
        )
        assertEquals(
            SemanticCanonical.IdentityVerdict.SAME_IDENTITY_DIVERGENT,
            SemanticCanonical.classifyIdentity("id-1", h1, "id-1", h2),
        )
        assertEquals(
            SemanticCanonical.IdentityVerdict.DISTINCT_IDENTITY_SAME_CONTENT,
            SemanticCanonical.classifyIdentity("id-1", h1, "id-2", h1),
        )
        assertEquals(
            SemanticCanonical.IdentityVerdict.DISTINCT_CONTENT,
            SemanticCanonical.classifyIdentity("id-1", h1, "id-2", h2),
        )
    }

    @Test
    fun `分支正交 - 切换 selectIndex 不改正文指纹`() {
        val n1 = node(listOf(msg(listOf(UIMessagePart.Text("分支1"))), msg(listOf(UIMessagePart.Text("分支2")))), selectIndex = 0)
        val n2 = n1.copy(selectIndex = 1, selectAt = 999L, selectDevice = "平板B")
        assertEquals(SemanticCanonical.nodeContentHash(n1), SemanticCanonical.nodeContentHash(n2))
        assertEquals(
            SemanticCanonical.nodeSelectionHash(n1),
            SemanticCanonical.nodeSelectionHash(n1.copy(selectAt = 999L, selectDevice = "平板B")),
        )
        assertNotEquals(SemanticCanonical.nodeSelectionHash(n1), SemanticCanonical.nodeSelectionHash(n2))
    }

    @Test
    fun `元数据 LWW 过程戳与集合顺序不得造成元数据不同`() {
        val a = conv(
            nodes = emptyList(),
            config = ConversationConfig(enabledSkills = setOf("s1", "s2")),
            updateAt = 1000L,
            titleAt = 111L,
            titleDevice = "手机A",
        )
        val b = conv(
            nodes = emptyList(),
            config = ConversationConfig(enabledSkills = setOf("s2", "s1")),
            updateAt = 9999L,
            titleAt = 888L,
            titleDevice = "平板B",
        )
        assertEquals(SemanticCanonical.metadataHash(a), SemanticCanonical.metadataHash(b))
        assertNotEquals(
            SemanticCanonical.metadataHash(a),
            SemanticCanonical.metadataHash(a.copy(title = "改过的标题")),
        )
    }

    @Test
    fun `活动区差异不计入待处理差异`() {
        val user = msg(listOf(UIMessagePart.Text("问题")), id = msgId, time = LocalDateTime(2026, 12, 1, 0, 0, 1))
        val a = conv(listOf(node(listOf(user), nodeId)))
        // 对端正在流式生成一条未完成助手回复 + 工具过程字段变化
        val streaming = UIMessage(
            id = Uuid.parse("00000000-0000-0000-0000-000000000031"),
            role = MessageRole.ASSISTANT,
            parts = listOf(UIMessagePart.Text("半截回答")),
            createdAt = LocalDateTime(2026, 12, 1, 0, 0, 5),
            finishedAt = null,
        )
        val b = conv(listOf(node(listOf(user, streaming), nodeId)))
        val verdict = SemanticReconcile.diff(convId.toString(), a, b)
        assertEquals(SemanticReconcile.Kind.ACTIVE_ONLY, verdict.kind)
        assertTrue(verdict.stableEqual)
        assertFalse(verdict.fullEqual)
        assertFalse("活动区差异不能出现在待处理差异里", verdict.isPending)
        assertEquals(0, SemanticReconcile.pendingCount(listOf(verdict)))
    }

    @Test
    fun `已定稿正文差异必须进入待处理差异并下钻到消息`() {
        val u1 = msg(listOf(UIMessagePart.Text("问题")), id = msgId, time = LocalDateTime(2026, 12, 1, 0, 0, 1))
        val a1 = msg(
            listOf(UIMessagePart.Text("回答A")),
            id = Uuid.parse("00000000-0000-0000-0000-000000000031"),
            role = MessageRole.ASSISTANT,
            time = LocalDateTime(2026, 12, 1, 0, 0, 2),
            finishedAt = LocalDateTime(2026, 12, 1, 0, 0, 3),
        )
        val a = conv(listOf(node(listOf(u1, a1), nodeId)))
        val b = conv(listOf(node(listOf(u1, a1.copy(parts = listOf(UIMessagePart.Text("回答B")))), nodeId)))
        val verdict = SemanticReconcile.diff(convId.toString(), a, b)
        assertEquals(SemanticReconcile.Kind.CONTENT_DIFF, verdict.kind)
        assertTrue(verdict.isPending)
        assertEquals(listOf(nodeId.toString()), verdict.divergentNodeIds)
        assertEquals(listOf(a1.id.toString()), verdict.divergentMessageIds)
    }

    @Test
    fun `分支切换只判 SELECTION_DIFF 不判 CONTENT_DIFF`() {
        val m1 = msg(listOf(UIMessagePart.Text("分支A")), id = msgId)
        val m2 = msg(listOf(UIMessagePart.Text("分支B")), id = Uuid.parse("00000000-0000-0000-0000-000000000022"))
        val n = node(listOf(m1, m2), nodeId, selectIndex = 0)
        val a = conv(listOf(n))
        val b = conv(listOf(n.copy(selectIndex = 1)))
        val verdict = SemanticReconcile.diff(convId.toString(), a, b)
        assertEquals(SemanticReconcile.Kind.SELECTION_DIFF, verdict.kind)
        assertTrue(verdict.divergentNodeIds.isEmpty())
        assertEquals(listOf(nodeId.toString()), verdict.divergentSelectionNodeIds)
    }

    @Test
    fun `分层 Merkle 不变量 - 子树一致则父根一致`() {
        val n1 = node(listOf(msg(listOf(UIMessagePart.Text("A")))), nodeId)
        val c1 = conv(listOf(n1))
        val c2 = conv(listOf(n1.copy(selectAt = 12345L, isFavorite = true)))
        assertEquals(SemanticCanonical.conversationHash(c1), SemanticCanonical.conversationHash(c2))
        // 顺序打乱也不影响
        val n2 = node(listOf(msg(listOf(UIMessagePart.Text("B")))), Uuid.parse("00000000-0000-0000-0000-000000000012"))
        assertEquals(
            SemanticCanonical.conversationHash(conv(listOf(n1, n2))),
            SemanticCanonical.conversationHash(conv(listOf(n2, n1))),
        )
        assertNotEquals(
            SemanticCanonical.conversationHash(conv(listOf(n1))),
            SemanticCanonical.conversationHash(conv(listOf(n1, n2))),
        )
    }

    private fun msg(
        parts: List<UIMessagePart>,
        id: Uuid = msgId,
        role: MessageRole = MessageRole.USER,
        time: LocalDateTime = LocalDateTime(2026, 1, 1, 0, 0, 1),
        finishedAt: LocalDateTime? = null,
    ) = UIMessage(
        id = id,
        role = role,
        parts = parts,
        createdAt = time,
        finishedAt = finishedAt,
    )

    private fun node(
        messages: List<UIMessage>,
        id: Uuid = nodeId,
        selectIndex: Int = 0,
    ) = MessageNode(
        id = id,
        messages = messages,
        selectIndex = selectIndex,
        selectAt = 0L,
        selectDevice = "",
    )

    private fun conv(
        nodes: List<MessageNode>,
        config: ConversationConfig? = null,
        updateAt: Long = 1000L,
        titleAt: Long = 0L,
        titleDevice: String = "",
    ) = Conversation(
        id = convId,
        assistantId = DEFAULT_ASSISTANT_ID,
        title = "chat",
        messageNodes = nodes,
        createAt = java.time.Instant.ofEpochMilli(500L),
        updateAt = java.time.Instant.ofEpochMilli(updateAt),
        config = config,
        titleAt = titleAt,
        titleDevice = titleDevice,
    )
}
