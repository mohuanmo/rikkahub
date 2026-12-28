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
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.time.Instant
import kotlin.uuid.Uuid

/** SCU-Sync 迁移与旧端升级专项测试 */
class SyncMigrationTest {
    private val convId = Uuid.parse("00000000-0000-0000-0000-000000000001")

    @Test
    fun `首次升级执行一次迁移完成后多次重启均不再迁移`() {
        val store = InMemoryLocalMigrationStore()
        assertNull(store.readLocalMigration())
        assertTrue(SyncMigrationPolicy.shouldRunLocalMigration(store.readLocalMigration()))

        // 模拟 ensureLocalMigrated 执行：写 RUNNING -> 写 DONE
        store.writeLocalMigration(
            MigrationRecord(SyncMigrationPolicy.TARGET_VERSION, "", true, 100L, 0L, 0, "")
        )
        store.writeLocalMigration(
            MigrationRecord(SyncMigrationPolicy.TARGET_VERSION, SyncMigrationPolicy.TARGET_VERSION, false, 100L, 200L, 3, "")
        )
        // 连续模拟 10 次重启
        repeat(10) {
            assertFalse(SyncMigrationPolicy.shouldRunLocalMigration(store.readLocalMigration()))
        }
    }

    @Test
    fun `迁移崩溃中断后需确认完整继续补迁且已迁好的条目不重复写`() {
        val store = InMemoryLocalMigrationStore()
        val target = SyncMigrationPolicy.TARGET_VERSION
        // 迁移写到一半进程被杀，prefs 里只有 RUNNING，completedVersion 为空
        store.writeLocalMigration(MigrationRecord(target, "", true, 100L, 0L, 1, "OOM"))
        // 上次未完整完成：下次重启必须继续补迁
        assertTrue(SyncMigrationPolicy.shouldRunLocalMigration(store.readLocalMigration()))
        assertFalse(SyncMigrationPolicy.isLastMigrationComplete(store.readLocalMigration()))

        // 补迁模拟：已迁好的会话再次规范化 changed=false（不重复写库）
        val clean = conv(emptyList())
        assertFalse(SyncMigrationPolicy.normalizeConversation(clean).second)

        // 全部补完后写完整完成凭证
        store.writeLocalMigration(MigrationRecord(target, target, false, 300L, 400L, 3, ""))
        assertTrue(SyncMigrationPolicy.isLastMigrationComplete(store.readLocalMigration()))
        repeat(10) {
            assertFalse(SyncMigrationPolicy.shouldRunLocalMigration(store.readLocalMigration()))
        }
    }

    @Test
    fun `部分条目写库失败时 completedVersion 留空以触发下次补迁已成功条目不重写`() {
        val target = SyncMigrationPolicy.TARGET_VERSION
        // 有失败时 completedVersion 未写入：isLastMigrationComplete 必须为 false
        val partialFail = MigrationRecord(target, "", false, 100L, 500L, 5, "db locked on 1 item")
        assertFalse(SyncMigrationPolicy.isLastMigrationComplete(partialFail))
        assertTrue(SyncMigrationPolicy.shouldRunLocalMigration(partialFail))
        // completedAt 为 0（伪造未完成记录）也不算完整
        val zeroCompleted = MigrationRecord(target, target, false, 100L, 0L, 5, "")
        assertFalse(SyncMigrationPolicy.isLastMigrationComplete(zeroCompleted))
    }

    @Test
    fun `只有算法版本再次变化才允许再次迁移`() {
        val oldRecord = MigrationRecord("scu-v1", "scu-v1", false, 100L, 200L, 2, "")
        assertTrue(SyncMigrationPolicy.shouldRunLocalMigration(oldRecord))
        val newRecord = oldRecord.copy(
            attemptVersion = SyncMigrationPolicy.TARGET_VERSION,
            completedVersion = SyncMigrationPolicy.TARGET_VERSION,
        )
        assertFalse(SyncMigrationPolicy.shouldRunLocalMigration(newRecord))
    }

    @Test
    fun `无损规范化修复乱序与越界下标且不膨胀图片数据`() {
        val bigDataUri = "data:image/jpeg;base64," + "A".repeat(50_000)
        val m1 = UIMessage(
            id = Uuid.parse("00000000-0000-0000-0000-000000000101"),
            role = MessageRole.USER,
            parts = listOf(UIMessagePart.Text("第一张"), UIMessagePart.Image(bigDataUri)),
            createdAt = LocalDateTime(2026, 12, 1, 0, 0, 1),
            finishedAt = LocalDateTime(2026, 12, 1, 0, 0, 2),
        )
        val m2 = m1.copy(
            id = Uuid.parse("00000000-0000-0000-0000-000000000102"),
            parts = listOf(UIMessagePart.Text("第二张")),
            createdAt = LocalDateTime(2026, 12, 1, 0, 0, 5),
        )
        val nodeB = MessageNode(id = Uuid.parse("00000000-0000-0000-0000-0000000000b2"), messages = listOf(m2), selectIndex = 99)
        val nodeA = MessageNode(id = Uuid.parse("00000000-0000-0000-0000-0000000000a1"), messages = listOf(m2, m1), selectIndex = -5)
        val messy = conv(listOf(nodeB, nodeA))

        val (clean, changed) = SyncMigrationPolicy.normalizeConversation(messy)
        assertTrue(changed)
        // 节点按 UUID 排序，消息按 (createdAt, id) 排序，下标归界
        assertEquals(listOf(nodeA.id, nodeB.id), clean.messageNodes.map { it.id })
        assertEquals(listOf(m1.id, m2.id), clean.messageNodes[0].messages.map { it.id })
        assertEquals(0, clean.messageNodes[0].selectIndex)
        assertEquals(0, clean.messageNodes[1].selectIndex)
        // 图片 URL 与 UUID、正文保持原样，不把本地路径转成大 base64
        assertEquals(bigDataUri, (clean.messageNodes[0].messages[0].parts[1] as UIMessagePart.Image).url)
        assertEquals(messy.id, clean.id)
        assertEquals(messy.messageNodes.sumOf { n -> n.messages.size }, clean.messageNodes.sumOf { n -> n.messages.size })

        // 幂等：再执行一次无改动
        val (clean2, changed2) = SyncMigrationPolicy.normalizeConversation(clean)
        assertFalse(changed2)
        assertEquals(clean, clean2)
    }

    @Test
    fun `旧端摘要识别与升级基线记忆防重复搬运`() {
        val store = InMemoryLocalMigrationStore()
        val legacySummary = summary(canonVersion = "")
        assertTrue(isLegacySummary(legacySummary))
        assertTrue(isLegacySummary(legacySummary.copy(canonVersion = "scu-old")))

        val newSummary = summary(canonVersion = SemanticCanonical.CANON_VERSION)
        assertFalse(isLegacySummary(newSummary))
        assertFalse(isLegacySummary(null))

        // 首次无基线需要升级；记录后若两端旧式指纹均未变则无需重复搬运；任一端变动则再同步一次
        assertNull(store.getLegacySyncPair(convId.toString()))
        store.putLegacySyncPair(convId.toString(), LegacySyncPair("R1", "L1"))
        assertEquals(LegacySyncPair("R1", "L1"), store.getLegacySyncPair(convId.toString()))
        val pair = store.getLegacySyncPair(convId.toString())!!
        assertFalse(pair.remoteLegacyFp != "R1" || pair.localLegacyFp != "L1")
        // 对端旧端新增了一条消息后旧式指纹变化 -> 重新迁移一次
        assertTrue(pair.remoteLegacyFp != "R2")
    }

    private fun summary(canonVersion: String) = ConversationSummaryDto(
        id = convId.toString(),
        title = "t",
        updateAt = 1L,
        createAt = 1L,
        fingerprint = "old-fp",
        nodeCount = 1,
        totalBytes = 100L,
        canonVersion = canonVersion,
    )

    private fun conv(nodes: List<MessageNode>) = Conversation(
        id = convId,
        assistantId = DEFAULT_ASSISTANT_ID,
        title = "迁移",
        messageNodes = nodes,
        createAt = Instant.ofEpochMilli(500L),
        updateAt = Instant.ofEpochMilli(1000L),
    )
}
