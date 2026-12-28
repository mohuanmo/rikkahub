package me.rerere.rikkahub.data.sync.p2p

import kotlinx.datetime.LocalDateTime
import me.rerere.ai.core.MessageRole
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessageAnnotation
import me.rerere.ai.ui.UIMessagePart
import me.rerere.rikkahub.data.datastore.DEFAULT_ASSISTANT_ID
import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.model.MessageNode
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.time.Instant
import kotlin.uuid.Uuid

/**
 * SCU-Sync 第二轮对抗性审查测试：
 * 覆盖上一轮未发现的身份/内容哈希耦合、媒体漏检、parts 顺序、
 * 真实多节点流式活动区、尾部用户消息稳定区、JCS 数字规范化、selectIndex 指向等问题。
 */
class SemanticCanonicalAuditTest {
    private val convId = Uuid.parse("00000000-0000-0000-0000-000000000001")

    @Test
    fun `审查1 同语义不同 UUID 的消息内容哈希应可比较以支持 S3`() {
        val m1 = msg(listOf(UIMessagePart.Text("相同内容")), id = uuid(1))
        val m2 = msg(listOf(UIMessagePart.Text("相同内容")), id = uuid(2))
        assertEquals(SemanticCanonical.classifyIdentity(m1.id.toString(), SemanticCanonical.messageHash(m1), m2.id.toString(), SemanticCanonical.messageHash(m2)), SemanticCanonical.IdentityVerdict.DISTINCT_IDENTITY_SAME_CONTENT)
    }

    @Test
    fun `审查2 同一位置换成另一张 data 或 http 图片必须检出`() {
        val a = msg(listOf(UIMessagePart.Image("data:image/png;base64,AAAA")))
        val b = msg(listOf(UIMessagePart.Image("data:image/png;base64,BBBB")))
        assertNotEquals(SemanticCanonical.messageHash(a), SemanticCanonical.messageHash(b))

        val h1 = msg(listOf(UIMessagePart.Image("https://example.com/1.png")))
        val h2 = msg(listOf(UIMessagePart.Image("https://example.com/2.png")))
        assertNotEquals(SemanticCanonical.messageHash(h1), SemanticCanonical.messageHash(h2))
    }

    @Test
    fun `审查3 助手消息两段不同 Text 交换顺序必须检出`() {
        val a = msg(listOf(UIMessagePart.Text("第一步"), UIMessagePart.Text("第二步"))).copy(role = MessageRole.ASSISTANT)
        val b = msg(listOf(UIMessagePart.Text("第二步"), UIMessagePart.Text("第一步"))).copy(role = MessageRole.ASSISTANT)
        assertNotEquals(SemanticCanonical.messageHash(a), SemanticCanonical.messageHash(b))
    }

    @Test
    fun `审查4 真实多节点模型下对端在新节点流式生成不得报 CONTENT_DIFF`() {
        val u1 = msg(listOf(UIMessagePart.Text("问题")), id = uuid(11), time = LocalDateTime(2026, 12, 1, 0, 0, 1))
        val streaming = msg(
            listOf(UIMessagePart.Text("半截回答")),
            id = uuid(12),
            role = MessageRole.ASSISTANT,
            time = LocalDateTime(2026, 12, 1, 0, 0, 2),
            finishedAt = null,
        )
        // 真实代码 MessageNode.of：每个消息独立节点；两端同一已有消息共享同一 nodeId
        val userNode = MessageNode.of(u1)
        val local = conv(listOf(userNode, MessageNode.of(streaming)))
        val remote = conv(listOf(userNode))
        val verdict = SemanticReconcile.diff(convId.toString(), local, remote)
        assertEquals(SemanticReconcile.Kind.ACTIVE_ONLY, verdict.kind)
        assertTrue(verdict.stableEqual)
        assertFalse(verdict.isPending)
    }

    @Test
    fun `审查5 最后一条已定稿用户消息正文不同不得被稳定区吞掉`() {
        val ua = msg(listOf(UIMessagePart.Text("你好")), id = uuid(21), time = LocalDateTime(2026, 12, 1, 0, 0, 1))
        val ub = msg(listOf(UIMessagePart.Text("再见")), id = uuid(21), time = LocalDateTime(2026, 12, 1, 0, 0, 1))
        val sharedNodeId = uuid(22)
        val verdict = SemanticReconcile.diff(
            convId.toString(),
            conv(listOf(MessageNode(id = sharedNodeId, messages = listOf(ua)))),
            conv(listOf(MessageNode(id = sharedNodeId, messages = listOf(ub)))),
        )
        assertFalse("用户消息正文不同不能被 stableTail 当成活动区隐藏", verdict.stableEqual)
        assertTrue(verdict.isPending)
    }

    @Test
    fun `审查6 RFC8785 数字规范化 1 与 1点0 等价`() {
        assertEquals(
            SemanticCanonical.canonicalJson("""{"n":1,"m":1.50}"""),
            SemanticCanonical.canonicalJson("""{"n":1.0,"m":1.5}"""),
        )
    }

    @Test
    fun `审查7 列表顺序未规范化经合并引擎规范化后选择收敛`() {
        val m1 = msg(listOf(UIMessagePart.Text("早")), id = uuid(31), time = LocalDateTime(2026, 12, 1, 0, 0, 1), finishedAt = LocalDateTime(2026, 12, 1, 0, 0, 5))
        val m2 = msg(listOf(UIMessagePart.Text("晚")), id = uuid(32), time = LocalDateTime(2026, 12, 1, 0, 0, 2), finishedAt = LocalDateTime(2026, 12, 1, 0, 0, 5))
        val nId = uuid(30)
        val cA = conv(listOf(MessageNode(id = nId, messages = listOf(m1, m2), selectIndex = 0)))
        val cB = conv(listOf(MessageNode(id = nId, messages = listOf(m2, m1), selectIndex = 0)))
        val mergedA = ConversationMergeEngine.merge(cA, cB, "A", "B").conversation
        val mergedB = ConversationMergeEngine.merge(cB, cA, "B", "A").conversation
        assertTrue(SemanticReconcile.isConverged(mergedA, mergedB))
    }

    @Test
    fun `审查8 网页引用 annotations 差异必须检出`() {
        val a = msg(listOf(UIMessagePart.Text("答案")))
        val b = a.copy(annotations = listOf(UIMessageAnnotation.UrlCitation("来源", "https://example.com")))
        assertNotEquals(SemanticCanonical.messageHash(a), SemanticCanonical.messageHash(b))
    }

    @Test
    fun `审查9 媒体 resolver 下同一图片跨格式收敛而不同图片收敛失败可检出`() {
        val resolver = MediaTokenResolver { url ->
            when (url) {
                "file:///sdcard/pic1.png" -> "data:image/png;base64,PIC1"
                else -> url
            }
        }
        val local = msg(listOf(UIMessagePart.Image("file:///sdcard/pic1.png")))
        val peerSame = msg(listOf(UIMessagePart.Image("data:image/png;base64,PIC1")))
        val peerDiff = msg(listOf(UIMessagePart.Image("data:image/png;base64,PIC2")))
        assertEquals(
            SemanticCanonical.messageHash(local, resolver),
            SemanticCanonical.messageHash(peerSame, resolver),
        )
        assertNotEquals(
            SemanticCanonical.messageHash(local, resolver),
            SemanticCanonical.messageHash(peerDiff, resolver),
        )
    }

    @Test
    fun `审查10 用户消息正文末尾差异保留但流式助手节点不影响稳定区`() {
        val u = msg(listOf(UIMessagePart.Text("已定稿问题")), id = uuid(41))
        val s1 = msg(listOf(UIMessagePart.Text("流式1")), id = uuid(42), role = MessageRole.ASSISTANT, finishedAt = null)
        val s2 = msg(listOf(UIMessagePart.Text("流式2")), id = uuid(43), role = MessageRole.ASSISTANT, finishedAt = null)
        val uNode = MessageNode.of(u)
        val base = conv(listOf(uNode))
        val a = conv(listOf(uNode, MessageNode.of(s1)))
        val b = conv(listOf(uNode, MessageNode.of(s2)))
        assertEquals(SemanticCanonical.stableConversationHash(base), SemanticCanonical.stableConversationHash(a))
        assertEquals(SemanticCanonical.stableConversationHash(a), SemanticCanonical.stableConversationHash(b))
    }

    private fun uuid(n: Int): Uuid = Uuid.parse("00000000-0000-0000-0000-%012d".format(n))

    private fun msg(
        parts: List<UIMessagePart>,
        id: Uuid = uuid(99),
        role: MessageRole = MessageRole.USER,
        time: LocalDateTime = LocalDateTime(2026, 12, 1, 0, 0, 1),
        finishedAt: LocalDateTime? = LocalDateTime(2026, 12, 1, 0, 0, 3),
    ) = UIMessage(id = id, role = role, parts = parts, createdAt = time, finishedAt = finishedAt)

    private fun conv(nodes: List<MessageNode>) = Conversation(
        id = convId,
        assistantId = DEFAULT_ASSISTANT_ID,
        title = "chat",
        messageNodes = nodes,
        createAt = Instant.ofEpochMilli(500L),
        updateAt = Instant.ofEpochMilli(1000L),
    )
}
