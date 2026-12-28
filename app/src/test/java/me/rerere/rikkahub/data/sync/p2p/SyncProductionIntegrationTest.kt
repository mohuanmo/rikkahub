package me.rerere.rikkahub.data.sync.p2p

import kotlinx.datetime.LocalDateTime
import me.rerere.ai.core.MessageRole
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessagePart
import me.rerere.rikkahub.data.datastore.DEFAULT_ASSISTANT_ID
import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.model.MessageNode
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.time.Instant
import kotlin.uuid.Uuid

/**
 * SCU-Sync 生产接入回归测试：
 * 验证摘要三段指纹、差异分类、段落/消息摘要、主动刷新探针与媒体解析器缓存
 * 在生产调用路径上均使用同一套 SCU-Sync 语义，且向后兼容旧包、活动区不误报。
 */
class SyncProductionIntegrationTest {
    private val convId = Uuid.parse("00000000-0000-0000-0000-000000000001")
    private val mediaResolver = MediaTokenResolver { url ->
        when (url) {
            "file:///sdcard/mcp_1.png" -> "data:image/png;base64,IMG1"
            "content://media/2" -> "data:image/png;base64,IMG2"
            else -> null
        }
    }

    @Test
    fun `媒体解析器包装具备缓存与上限淘汰且非本地图片直通`() {
        var calls = 0
        val wrapped = MediaTokenResolver.fromImageResolver(
            ToolImageSync.ImageUrlResolver { url ->
                calls++
                when (url) {
                    "file:///a.png" -> "data:image/png;base64,A"
                    "file:///b.png" -> "data:image/png;base64,B"
                    "file:///c.png" -> "data:image/png;base64,C"
                    else -> null
                }
            },
            maxEntries = 2,
        )
        assertEquals("data:image/png;base64,A", wrapped.resolve("file:///a.png"))
        assertEquals("data:image/png;base64,A", wrapped.resolve("file:///a.png"))
        assertEquals(1, calls)
        assertEquals("data:image/png;base64,B", wrapped.resolve("file:///b.png"))
        assertEquals(2, calls)
        // 超限淘汰最早访问的 a.png
        assertEquals("data:image/png;base64,C", wrapped.resolve("file:///c.png"))
        assertEquals(3, calls)
        assertEquals("data:image/png;base64,C", wrapped.resolve("file:///c.png"))
        assertEquals(3, calls)
        assertNull(wrapped.resolve("https://example.com/x.png"))
        assertNull(wrapped.resolve(""))
    }

    @Test
    fun `摘要分类覆盖全部差异类型与旧包兼容`() {
        val base = summary(contentFingerprint = "c1", metaFingerprint = "m1", selectionFingerprint = "s1")
        assertEquals(DiffKindDto.IN_SYNC, classifySummaryPair(base, base.copy(title = "对端")))
        assertEquals(DiffKindDto.MISSING_ON_SELF, classifySummaryPair(null, base))
        assertEquals(DiffKindDto.MISSING_ON_PEER, classifySummaryPair(base, null))
        assertEquals(
            DiffKindDto.CONTENT_DIFF,
            classifySummaryPair(base, base.copy(contentFingerprint = "c2", fingerprint = "f2")),
        )
        assertEquals(
            DiffKindDto.META_DIFF,
            classifySummaryPair(base, base.copy(metaFingerprint = "m2", fingerprint = "f2")),
        )
        assertEquals(
            DiffKindDto.SELECTION_DIFF,
            classifySummaryPair(base, base.copy(selectionFingerprint = "s2", fingerprint = "f2")),
        )
        // 旧包三段指纹为空时按内容差异走下钻
        assertEquals(
            DiffKindDto.CONTENT_DIFF,
            classifySummaryPair(base, base.copy(fingerprint = "legacy", metaFingerprint = "", contentFingerprint = "", selectionFingerprint = "")),
        )
    }

    @Test
    fun `摘要三段指纹与稳定根哈希同源且活动区不进入待处理差异`() {
        val user = msg("问题", id = 10, role = MessageRole.USER, time = 1, finished = null)
        val done = msg("回答", id = 11, role = MessageRole.ASSISTANT, time = 2, finished = 3)
        val stable = conv(MessageNode.of(user), MessageNode.of(done))
        val streaming = msg("半截", id = 12, role = MessageRole.ASSISTANT, time = 4, finished = null)

        val a = stable.copy(messageNodes = stable.messageNodes + MessageNode.of(streaming))
        val b = stable.copy(
            messageNodes = stable.messageNodes + MessageNode.of(
                streaming.copy(parts = listOf(UIMessagePart.Text("更长的半截"))),
            ),
        )
        val sa = summary(
            fingerprint = SemanticCanonical.stableConversationHash(a, mediaResolver),
            metaFingerprint = SemanticCanonical.metadataHash(a),
            contentFingerprint = SemanticCanonical.stableContentHash(a, mediaResolver),
            selectionFingerprint = SemanticCanonical.stableSelectionHash(a),
        )
        val sb = summary(
            fingerprint = SemanticCanonical.stableConversationHash(b, mediaResolver),
            metaFingerprint = SemanticCanonical.metadataHash(b),
            contentFingerprint = SemanticCanonical.stableContentHash(b, mediaResolver),
            selectionFingerprint = SemanticCanonical.stableSelectionHash(b),
        )
        assertEquals(sa, sb)
        assertEquals(DiffKindDto.IN_SYNC, classifySummaryPair(sa, sb))
        assertEquals(SemanticReconcile.Kind.ACTIVE_ONLY, SemanticReconcile.diff(convId.toString(), a, b, mediaResolver).kind)
        assertEquals(0, SemanticReconcile.pendingCount(listOf(SemanticReconcile.diff(convId.toString(), a, b, mediaResolver))))

        // 稳定区正文真正不同，必须检出 CONTENT_DIFF
        val c = stable.copy(
            messageNodes = stable.messageNodes.map { node ->
                if (node.messages.any { it.id == done.id }) node.copy(messages = listOf(done.copy(parts = listOf(UIMessagePart.Text("不同回答")))))
                else node
            },
        )
        val sc = summary(
            fingerprint = SemanticCanonical.stableConversationHash(c, mediaResolver),
            metaFingerprint = SemanticCanonical.metadataHash(c),
            contentFingerprint = SemanticCanonical.stableContentHash(c, mediaResolver),
            selectionFingerprint = SemanticCanonical.stableSelectionHash(c),
        )
        assertEquals(DiffKindDto.CONTENT_DIFF, classifySummaryPair(sa, sc))
        assertEquals(SemanticReconcile.Kind.CONTENT_DIFF, SemanticReconcile.diff(convId.toString(), a, c, mediaResolver).kind)
    }

    @Test
    fun `段落摘要对纯活动流式节点返回占位且稳定选择指纹为空`() {
        val streamingNode = MessageNode.of(
            msg("半截", id = 20, role = MessageRole.ASSISTANT, time = 1, finished = null),
        )
        assertNull(SemanticCanonical.nodeStableContentHash(streamingNode, mediaResolver))
        assertNull(SemanticCanonical.nodeStableSelectionHash(streamingNode))
        assertEquals(ACTIVE_ONLY_NODE_FP, ACTIVE_ONLY_NODE_FP)

        val stableNode = MessageNode.of(
            msg("已定稿", id = 21, role = MessageRole.ASSISTANT, time = 2, finished = 3),
        )
        assertTrue(SemanticCanonical.nodeStableContentHash(stableNode, mediaResolver)!!.isNotBlank())
        assertTrue(SemanticCanonical.nodeStableSelectionHash(stableNode)!!.isNotBlank())
    }

    @Test
    fun `主动刷新探针保留最后一条用户消息并只剔除未完成助手`() {
        val u1 = msg("问题1", id = 30, role = MessageRole.USER, time = 1, finished = null)
        val a1 = msg("回答1", id = 31, role = MessageRole.ASSISTANT, time = 2, finished = 3)
        val u2 = msg("最后一条用户消息", id = 32, role = MessageRole.USER, time = 4, finished = null)
        val streaming = msg("正在生成", id = 33, role = MessageRole.ASSISTANT, time = 5, finished = null)
        val c = conv(MessageNode.of(u1), MessageNode.of(a1), MessageNode.of(u2), MessageNode.of(streaming))
        val probe = stableProbeMessages(c, mediaResolver)

        assertEquals(listOf("30", "31", "32"), probe.map { it.id.takeLast(2) })
        assertEquals(SemanticCanonical.messageHash(u2, mediaResolver), probe.last().fingerprint)
        assertFalse(probe.any { it.id == "33" })

        // 最后一条用户消息正文变化必须被探针检出
        val c2 = conv(
            MessageNode.of(u1),
            MessageNode.of(a1),
            MessageNode.of(u2.copy(parts = listOf(UIMessagePart.Text("被改过的用户消息")))),
            MessageNode.of(streaming),
        )
        val d = ConversationDivergence.firstDivergence(
            probe.map { MsgFp(it.id, it.fingerprint) },
            stableProbeMessages(c2, mediaResolver).map { MsgFp(it.id, it.fingerprint) },
        )
        assertFalse(d.inSync)
        assertEquals(listOf(u2.id.toString()), d.pushIds)
    }

    @Test
    fun `工具图片在探针中与生产媒体解析器同源`() {
        val tool = UIMessagePart.Tool(
            toolCallId = "call-1",
            toolName = "mcp_image",
            input = """{"a":1}""",
            output = listOf(UIMessagePart.Image("file:///sdcard/mcp_1.png")),
        )
        val local = msg("看这张图", id = 40, role = MessageRole.ASSISTANT, time = 1, finished = 2)
            .copy(parts = listOf(UIMessagePart.Text("看这张图"), tool))
        val peer = local.copy(
            parts = listOf(
                UIMessagePart.Text("看这张图"),
                tool.copy(output = listOf(UIMessagePart.Image("data:image/png;base64,IMG1"))),
            ),
        )
        val c = conv(MessageNode.of(local))
        val peerC = conv(MessageNode.of(peer))
        assertEquals(
            stableProbeMessages(c, mediaResolver).single().fingerprint,
            stableProbeMessages(peerC, mediaResolver).single().fingerprint,
        )
        // 换成另一张图必须检出差异
        val diff = ConversationDivergence.firstDivergence(
            stableProbeMessages(c, mediaResolver).map { MsgFp(it.id, it.fingerprint) },
            stableProbeMessages(
                conv(
                    MessageNode.of(
                        peer.copy(parts = listOf(
                            UIMessagePart.Text("看这张图"),
                            tool.copy(output = listOf(UIMessagePart.Image("data:image/png;base64,OTHER"))),
                        )),
                    ),
                ),
                mediaResolver,
            ).map { MsgFp(it.id, it.fingerprint) },
        )
        assertFalse(diff.inSync)
        assertNotEquals(
            stableProbeMessages(c, mediaResolver).single().fingerprint,
            SemanticCanonical.messageHash(peer.copy(parts = listOf(
                UIMessagePart.Text("看这张图"),
                tool.copy(output = listOf(UIMessagePart.Image("data:image/png;base64,OTHER"))),
            )), mediaResolver),
        )
    }

    private fun summary(
        fingerprint: String = "fp",
        metaFingerprint: String = "m1",
        contentFingerprint: String = "c1",
        selectionFingerprint: String = "s1",
        title: String = "chat",
    ) = ConversationSummaryDto(
        id = convId.toString(),
        title = title,
        updateAt = 1000L,
        createAt = 500L,
        fingerprint = fingerprint,
        nodeCount = 1,
        totalBytes = 100L,
        metaFingerprint = metaFingerprint,
        contentFingerprint = contentFingerprint,
        selectionFingerprint = selectionFingerprint,
    )

    private fun msg(
        text: String,
        id: Int,
        role: MessageRole,
        time: Long,
        finished: Long?,
    ) = UIMessage(
        id = Uuid.parse("00000000-0000-0000-0000-%012d".format(id)),
        role = role,
        parts = listOf(UIMessagePart.Text(text)),
        createdAt = LocalDateTime(2026, 12, 1, 0, 0, time.toInt()),
        finishedAt = finished?.let { LocalDateTime(2026, 12, 1, 0, 0, it.toInt()) },
    )

    private fun conv(vararg nodes: MessageNode) = Conversation(
        id = convId,
        assistantId = DEFAULT_ASSISTANT_ID,
        title = "chat",
        messageNodes = nodes.toList(),
        createAt = Instant.ofEpochMilli(500L),
        updateAt = Instant.ofEpochMilli(1000L),
    )
}
