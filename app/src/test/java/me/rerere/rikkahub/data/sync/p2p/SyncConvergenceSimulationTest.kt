package me.rerere.rikkahub.data.sync.p2p

import kotlinx.datetime.LocalDateTime
import kotlinx.datetime.TimeZone
import kotlinx.datetime.toInstant
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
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
import org.junit.Assert.assertTrue
import org.junit.Test
import java.time.Instant
import kotlin.random.Random
import kotlin.uuid.Uuid

/**
 * SCU-Sync 动态模拟测试：两台设备双端多轮同步，注入乱序、重复、过程字段变异、
 * 工具图片、分支切换、元数据修改与活动区流式，验证收敛与「待处理差异」归零。
 *
 * 使用固定随机种子，结果完全可复现。
 */
class SyncConvergenceSimulationTest {
    private val convId = Uuid.parse("00000000-0000-0000-0000-000000000001")
    private val nodeId = Uuid.parse("00000000-0000-0000-0000-000000000011")
    private val deviceA = "手机A"
    private val deviceB = "平板B"
    private val deviceC = "桌面C"

    /** 模拟 SyncImageResolver：本地 file:// / content:// 解析为可移植 data URI 标识 */
    private val mediaResolver = MediaTokenResolver { url ->
        if (url.startsWith("file://") || url.startsWith("content://")) {
            "data:image/png;base64," + FileSync.sha256(url.toByteArray())
        } else url
    }

    @Test
    fun `双端随机操作与过程字段变异下每轮收敛且待处理差异归零`() = simulate(seed = 20261226, rounds = 40)

    @Test
    fun `双端并发分支与标题 LWW 收敛`() = simulate(seed = 778899, rounds = 40, branchHeavy = true)

    private fun simulate(seed: Int, rounds: Int, branchHeavy: Boolean = false) {
        val random = Random(seed)
        var a = emptyConversation()
        var b = emptyConversation()
        var clock = 1_000L

        repeat(rounds) { round ->
            // 1) 在随机一侧施加一次本地操作
            val onA = random.nextBoolean()
            val actor = if (onA) deviceA else deviceB
            val apply: (Conversation) -> Conversation = when (random.nextInt(if (branchHeavy) 5 else 6)) {
                0 -> { c -> c.appendMessage(newUserMessage(clock++, random)) }
                1 -> { c -> c.appendMessage(newAssistantWithToolImage(clock++, random, actor)) }
                2 -> { c -> c.appendBranch(clock++, random, actor) }
                3 -> { c -> c.switchBranch(random, actor) }
                4 -> { c -> c.copy(title = "标题-${round}", titleAt = clock++, titleDevice = actor) }
                else -> { c -> c.copy(config = ConversationConfig(enabledSkills = setOf("s1", "s2", "s3").shuffled(random).toSet())) }
            }
            if (onA) a = apply(a) else b = apply(b)

            // 2) 模拟传输过程：对端收到的是「过程字段变异后的同一语义内容」
            //    例如本地 finishedAt/usage/Tool.startedAt/图片 url 形式/metadata 顺序不同
            val aToB = mutateInTransit(a, deviceB, random)
            val bToA = mutateInTransit(b, deviceA, random)

            // 3) 双向对账（各自合并），并注入一次重复投递，验证幂等
            val mergedA1 = ConversationMergeEngine.merge(a, bToA, deviceA, deviceB).conversation
            val mergedB1 = ConversationMergeEngine.merge(b, aToB, deviceB, deviceA).conversation
            a = ConversationMergeEngine.merge(mergedA1, bToA, deviceA, deviceB).conversation
            b = ConversationMergeEngine.merge(mergedB1, aToB, deviceB, deviceA).conversation

            // 4) 每轮断言：完整根哈希收敛 + 稳定区待处理差异为零
            assertEquals(
                "第 $round 轮后两端完整根哈希必须相等（seed=$seed）",
                SemanticCanonical.conversationHash(a, mediaResolver),
                SemanticCanonical.conversationHash(b, mediaResolver),
            )
            val verdict = SemanticReconcile.diff(convId.toString(), a, b, mediaResolver)
            assertEquals(SemanticReconcile.Kind.IN_SYNC, verdict.kind)
            assertFalse(verdict.isPending)
            assertEquals(0, SemanticReconcile.pendingCount(listOf(verdict)))
        }

        // 最终再断言一次合并交换律（语义收敛与角色无关）
        val ab = ConversationMergeEngine.merge(a, b, deviceA, deviceB).conversation
        val ba = ConversationMergeEngine.merge(b, a, deviceB, deviceA).conversation
        assertEquals(
            SemanticCanonical.conversationHash(ab, mediaResolver),
            SemanticCanonical.conversationHash(ba, mediaResolver),
        )
    }

    @Test
    fun `三设备真实多节点与多候选分支含离线滞后压力模拟收敛`() {
        simulateThreeDevices(seed = 314159, rounds = 150)
        simulateThreeDevices(seed = 926535, rounds = 150)
    }

    private fun simulateThreeDevices(seed: Int, rounds: Int) {
        val random = Random(seed)
        var a = emptyConversation()
        var b = emptyConversation()
        var c = emptyConversation()
        val devices = listOf(deviceA, deviceB, deviceC)
        var clock = 10_000L

        fun stateOf(i: Int) = when (i) { 0 -> a; 1 -> b; else -> c }
        fun put(i: Int, v: Conversation) { when (i) { 0 -> a = v; 1 -> b = v; else -> c = v } }
        fun syncPair(i: Int, j: Int) {
            val ci = stateOf(i)
            val cj = stateOf(j)
            val ti = ci.mergePeer(cj, devices[i], devices[j])
            val tj = cj.mergePeer(ci, devices[j], devices[i])
            put(i, ti)
            put(j, tj)
        }

        repeat(rounds) { round ->
            // 1) 随机一台设备本地产生操作（离线设备也会产生未同步操作）
            val actorIdx = random.nextInt(3)
            val actor = devices[actorIdx]
            val cur = stateOf(actorIdx)
            val next = when (random.nextInt(6)) {
                0 -> cur.appendNewNode(newUserMessage(clock++, random))
                1 -> cur.appendNewNode(newAssistantWithToolImage(clock++, random, actor))
                2 -> cur.addAlternativeToRandomNode(clock++, random, actor)
                3 -> cur.switchRandomBranch(random, actor, clock++)
                4 -> cur.copy(title = "T-$round", titleAt = clock++, titleDevice = actor)
                else -> cur.copy(config = ConversationConfig(enabledSkills = setOf("s3", "s1", "s2").shuffled(random).toSet()))
            }
            put(actorIdx, next)

            // 2) 随机让两台在线设备互传（第三台模拟离线滞后），在线对必须收敛
            val online = listOf(0, 1, 2).shuffled(random).take(2)
            syncPair(online[0], online[1])
            val h1 = SemanticCanonical.conversationHash(stateOf(online[0]), mediaResolver)
            val h2 = SemanticCanonical.conversationHash(stateOf(online[1]), mediaResolver)
            assertEquals("seed=$seed 第 $round 轮在线对完整根哈希不一致", h1, h2)
            assertEquals(
                0,
                SemanticReconcile.pendingCount(
                    listOf(
                        SemanticReconcile.diff(
                            convId.toString(), stateOf(online[0]), stateOf(online[1]), mediaResolver,
                        )
                    )
                ),
            )

            // 3) 每 10 轮（及最后一轮）三台全互联 gossip 收敛
            if (round % 10 == 9 || round == rounds - 1) {
                repeat(2) { syncPair(0, 1); syncPair(1, 2); syncPair(0, 2) }
                val ha = SemanticCanonical.conversationHash(a, mediaResolver)
                val hb = SemanticCanonical.conversationHash(b, mediaResolver)
                val hc = SemanticCanonical.conversationHash(c, mediaResolver)
                assertEquals("seed=$seed 第 $round 轮三台全互联未收敛", ha, hb)
                assertEquals("seed=$seed 第 $round 轮三台全互联未收敛", ha, hc)
            }
        }
    }

    @Test
    fun `新节点流式进行中稳定区哈希不变且完成后收敛`() {
        val u1 = newUserMessage(50, Random(1))
        val uNode = MessageNode.of(u1)
        val baseA = emptyConversation().copy(messageNodes = listOf(uNode))
        val baseB = emptyConversation().copy(messageNodes = listOf(uNode))
        val s1 = UIMessage(
            id = Uuid.random(),
            role = MessageRole.ASSISTANT,
            parts = listOf(UIMessagePart.Text("正在生成第一段")),
            createdAt = LocalDateTime(2026, 12, 1, 0, 0, 50),
            finishedAt = null,
        )
        val streamingA1 = baseA.appendNewNode(s1)
        // sortedNodes 按 nodeId 排序，不能假设流式节点在 lastIndex；必须按消息 id 精确定位
        val streamingNodeId = streamingA1.messageNodes
            .first { node -> node.messages.any { it.id == s1.id } }.id
        val streamingA2 = streamingA1.copy(
            messageNodes = streamingA1.messageNodes.map { n ->
                if (n.id != streamingNodeId) n
                else n.copy(messages = listOf(s1.copy(parts = listOf(UIMessagePart.Text("正在生成第一段和第二段")))))
            }
        )
        assertEquals(
            SemanticCanonical.stableConversationHash(baseB, mediaResolver),
            SemanticCanonical.stableConversationHash(streamingA1, mediaResolver),
        )
        assertEquals(
            SemanticCanonical.stableConversationHash(streamingA1, mediaResolver),
            SemanticCanonical.stableConversationHash(streamingA2, mediaResolver),
        )
        assertEquals(
            SemanticReconcile.Kind.ACTIVE_ONLY,
            SemanticReconcile.diff(convId.toString(), streamingA2, baseB, mediaResolver).kind,
        )
        // 完成后合入两端收敛
        val doneA = streamingA2.copy(
            messageNodes = streamingA2.messageNodes.map { n ->
                if (n.id != streamingNodeId) n
                else n.copy(messages = listOf(s1.copy(parts = listOf(UIMessagePart.Text("完整回答")), finishedAt = LocalDateTime(2026, 12, 1, 0, 1, 0))))
            }
        )
        val mergedB = baseB.mergePeer(doneA, deviceB, deviceA)
        val mergedA = doneA.mergePeer(baseB, deviceA, deviceB)
        assertEquals(
            SemanticCanonical.conversationHash(mergedA, mediaResolver),
            SemanticCanonical.conversationHash(mergedB, mediaResolver),
        )
    }

    private fun Conversation.mergePeer(other: Conversation, myName: String, peerName: String): Conversation {
        val mutatedOther = mutateInTransit(other, myName, Random(myName.hashCode() + other.updateAt.toEpochMilli()))
        return ConversationMergeEngine.merge(this, mutatedOther, myName, peerName).conversation
    }

    private fun Conversation.appendNewNode(message: UIMessage): Conversation =
        copy(
            messageNodes = ConversationMergeEngine.sortedNodes(messageNodes + MessageNode.of(message)),
            updateAt = java.time.Instant.ofEpochMilli(System.nanoTime() / 1_000_000L),
        )

    private fun Conversation.addAlternativeToRandomNode(ts: Long, random: Random, actor: String): Conversation {
        if (messageNodes.isEmpty()) return this
        val target = messageNodes.random(random)
        val candidate = if (target.role == MessageRole.USER) newUserMessage(ts, random)
        else newAssistantWithToolImage(ts, random, actor)
        return copy(
            messageNodes = messageNodes.map { n ->
                if (n.id != target.id) n else n.copy(
                    messages = (n.messages + candidate).sortedWith(compareBy<UIMessage> { it.createdAt }.thenBy { it.id.toString() }),
                    selectIndex = 0, // 下面重算新候选位置
                ).let { nn ->
                    val newIdx = nn.messages.indexOfFirst { it.id == candidate.id }.coerceAtLeast(0)
                    nn.copy(selectIndex = newIdx, selectAt = ts, selectDevice = actor)
                }
            },
            updateAt = java.time.Instant.ofEpochMilli(System.nanoTime() / 1_000_000L),
        )
    }

    private fun Conversation.switchRandomBranch(random: Random, actor: String, stamp: Long): Conversation {
        if (messageNodes.isEmpty()) return this
        val target = messageNodes.random(random)
        val idx = random.nextInt(target.messages.size.coerceAtLeast(1))
        return copy(
            messageNodes = messageNodes.map { n ->
                if (n.id != target.id) n else n.copy(selectIndex = idx, selectAt = stamp, selectDevice = actor)
            },
            updateAt = java.time.Instant.ofEpochMilli(System.nanoTime() / 1_000_000L),
        )
    }

    @Test
    fun `活动区流式进行中不影响稳定区待处理差异`() {
        val user = UIMessage(
            id = Uuid.parse("00000000-0000-0000-0000-000000000101"),
            role = MessageRole.USER,
            parts = listOf(UIMessagePart.Text("问题")),
            createdAt = LocalDateTime(2026, 12, 1, 0, 0, 1),
        )
        val base = emptyConversation().appendMessage(user)
        val streamingOnA = base.appendMessage(
            UIMessage(
                id = Uuid.parse("00000000-0000-0000-0000-000000000102"),
                role = MessageRole.ASSISTANT,
                parts = listOf(UIMessagePart.Text("A 生成到一半")),
                createdAt = LocalDateTime(2026, 12, 1, 0, 0, 2),
                finishedAt = null,
            )
        )
        val streamingOnB = base.appendMessage(
            UIMessage(
                id = Uuid.parse("00000000-0000-0000-0000-000000000102"),
                role = MessageRole.ASSISTANT,
                parts = listOf(UIMessagePart.Text("B 生成到另一半")),
                createdAt = LocalDateTime(2026, 12, 1, 0, 0, 2),
                finishedAt = null,
            )
        )
        val verdict = SemanticReconcile.diff(convId.toString(), streamingOnA, streamingOnB)
        assertTrue(verdict.stableEqual)
        assertEquals(SemanticReconcile.Kind.ACTIVE_ONLY, verdict.kind)
        assertEquals(0, SemanticReconcile.pendingCount(listOf(verdict)))
    }

    // -------------------------------------------------------------------------
    // 模拟工具：构造操作与传输变异
    // -------------------------------------------------------------------------

    /** 仅打乱 metadata 对象 key 顺序，不改变任何语义值 */
    private fun reverseKeys(meta: JsonObject?): JsonObject? =
        meta?.entries
            ?.sortedByDescending { it.key }
            ?.let { entries -> JsonObject(entries.associate { it.key to it.value }) }

    private fun emptyConversation() = Conversation(
        id = convId,
        assistantId = DEFAULT_ASSISTANT_ID,
        title = "chat",
        messageNodes = emptyList(),
        createAt = Instant.ofEpochMilli(1_000L),
        updateAt = Instant.ofEpochMilli(1_000L),
    )

    private fun newUserMessage(ts: Long, random: Random) = UIMessage(
        id = Uuid.random(),
        role = MessageRole.USER,
        parts = buildList {
            add(UIMessagePart.Text("用户问题-$ts"))
            if (random.nextBoolean()) add(UIMessagePart.Image("content://media/$ts"))
        }.shuffled(random),
        createdAt = LocalDateTime(2026, 12, 1, 0, (ts % 60).toInt(), (ts % 60).toInt()),
        finishedAt = null,
    )

    private fun newAssistantWithToolImage(ts: Long, random: Random, actor: String) = UIMessage(
        id = Uuid.random(),
        role = MessageRole.ASSISTANT,
        parts = listOf(
            UIMessagePart.Text("助手回答-$ts"),
            UIMessagePart.Tool(
                toolCallId = "tool-$ts",
                toolName = "mcp_image",
                input = """{"b":2,"a":1}""",
                output = listOf(UIMessagePart.Image("file:///sdcard/mcp_$ts.png")),
                metadata = JsonObject(mapOf("actor" to JsonPrimitive(actor))),
            ),
        ),
        createdAt = LocalDateTime(2026, 12, 1, 0, (ts % 60).toInt(), (ts % 60).toInt()),
        finishedAt = LocalDateTime(2026, 12, 1, 0, (ts % 60).toInt(), (ts % 60).toInt()),
    )

    private fun Conversation.appendMessage(message: UIMessage): Conversation {
        val node = MessageNode(id = nodeId, messages = listOf(message), selectIndex = 0)
        val existing = messageNodes.firstOrNull { it.id == nodeId }
        val merged = if (existing == null) {
            messageNodes + node
        } else {
            messageNodes.map { n ->
                if (n.id != nodeId) n
                else {
                    val msgs = (n.messages + message).sortedBy { it.createdAt.toInstant(TimeZone.UTC).toEpochMilliseconds() }
                    n.copy(messages = msgs, selectIndex = n.selectIndex.coerceIn(0, msgs.lastIndex))
                }
            }
        }
        return copy(messageNodes = ConversationMergeEngine.sortedNodes(merged), updateAt = Instant.ofEpochMilli(System.nanoTime() / 1_000_000L))
    }

    private fun Conversation.appendBranch(ts: Long, random: Random, actor: String): Conversation {
        val branchId = Uuid.random()
        val msg = newUserMessage(ts, random).copy(parts = listOf(UIMessagePart.Text("分支-$ts")))
        val node = MessageNode(
            id = branchId,
            messages = listOf(msg),
            selectIndex = 0,
            selectAt = ts,
            selectDevice = actor,
        )
        return copy(
            messageNodes = ConversationMergeEngine.sortedNodes(messageNodes + node),
            updateAt = Instant.ofEpochMilli(System.nanoTime() / 1_000_000L),
        )
    }

    private fun Conversation.switchBranch(random: Random, actor: String): Conversation {
        if (messageNodes.isEmpty()) return this
        val target = messageNodes.random(random)
        val idx = random.nextInt(target.messages.size.coerceAtLeast(1))
        return copy(
            messageNodes = messageNodes.map { n ->
                if (n.id != target.id) n else n.copy(selectIndex = idx, selectAt = System.nanoTime() / 1_000_000L, selectDevice = actor)
            },
            updateAt = Instant.ofEpochMilli(System.nanoTime() / 1_000_000L),
        )
    }

    /**
     * 模拟传输过程中的本地过程字段变异：
     * - finishedAt / usage / generationTimeMs / translation 变化
     * - Tool.startedAt / finishedAt / input JSON 字段顺序变化
     * - metadata JsonObject key 顺序变化
     * - 本地 file:// / content:// 图片经 SyncImageResolver 规范化为同一张图的 data: URI
     *   （注意：必须保持「同一张图」的语义等价；不能换成常量或别的图，否则属于真实内容差异）
     * - parts 顺序被接收端重排（正文/图片分通道到达）
     * 这些都不属于跨设备语义，新算法必须视而不见。
     */
    private fun mutateInTransit(conv: Conversation, receiver: String, random: Random): Conversation = conv.copy(
        // updateAt / titleAt / titleDevice 是 LWW 裁决输入，必须随 payload 原样传递，
        // 否则会人为制造「两端各自选出不同元数据版本」的非法因果，掩盖算法真实行为。
        messageNodes = conv.messageNodes.map { node ->
            node.copy(
                messages = node.messages.map { m ->
                    val mutatedParts = m.parts.map { p ->
                        when (p) {
                            is UIMessagePart.Image -> p.copy(
                                url = mediaResolver.resolve(p.url) ?: p.url,
                                metadata = reverseKeys(p.metadata),
                            )
                            is UIMessagePart.Tool -> p.copy(
                                input = """{"a":1,"b":2}""",
                                metadata = reverseKeys(p.metadata),
                                startedAt = kotlin.time.Instant.parse("2026-12-01T10:00:00Z"),
                                finishedAt = kotlin.time.Instant.parse("2026-12-01T10:00:05Z"),
                                output = p.output.map { o ->
                                    if (o is UIMessagePart.Image) o.copy(url = mediaResolver.resolve(o.url) ?: o.url)
                                    else o
                                },
                            )
                            is UIMessagePart.Text -> p.copy(
                                metadata = reverseKeys(p.metadata),
                            )
                            else -> p
                        }
                    }.let { list ->
                        if (m.role == MessageRole.USER) list.shuffled(random) else list
                    }
                    m.copy(
                        parts = mutatedParts,
                        finishedAt = if (m.finishedAt != null) LocalDateTime(2026, 12, 2, 0, 0, 1) else null,
                        usage = TokenUsage(999, 888),
                        generationTimeMs = 42L,
                        translation = "translated-$receiver",
                    )
                },
            )
        },
    )
}
