package me.rerere.rikkahub.data.sync.p2p

import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * 双设备"做梦"同步的核心算法：整理进度按 (conversationId) 取 max 合并，
 * 只前进不后退，且满足交换律/幂等，保证最后使用设备做完梦后另一端不会重复整理。
 */
class MemoryDreamSyncTest {

    private fun p(id: String, at: Long) = ConsolidationProgressDto(id, at)

    @Test
    fun `对端更新的进度被采纳`() {
        val remote = listOf(p("c1", 200), p("c2", 100))
        val local = mapOf("c1" to 100L, "c2" to 100L)
        val merged = mergeConsolidationProgresses(remote, local)
        assertEquals(listOf(p("c1", 200)), merged)
    }

    @Test
    fun `本地更新的进度保留（不被旧快照冲掉）`() {
        val remote = listOf(p("c1", 100))
        val local = mapOf("c1" to 300L)
        assertTrue(mergeConsolidationProgresses(remote, local).isEmpty())
    }

    @Test
    fun `本地没有的对话直接采纳`() {
        val remote = listOf(p("new", 50))
        assertEquals(listOf(p("new", 50)), mergeConsolidationProgresses(remote, emptyMap()))
    }

    @Test
    fun `交换律：A合并B与B合并A最终一致`() {
        val a = listOf(p("c1", 100), p("c2", 300))
        val b = listOf(p("c1", 250), p("c2", 200))
        val aMap = a.associate { it.conversationId to it.consolidatedAt }
        val bMap = b.associate { it.conversationId to it.consolidatedAt }

        // A 采纳 B
        val aAfter = (a + mergeConsolidationProgresses(b, aMap)).associate { it.conversationId to it.consolidatedAt }
        // B 采纳 A
        val bAfter = (b + mergeConsolidationProgresses(a, bMap)).associate { it.conversationId to it.consolidatedAt }

        assertEquals(aAfter, bAfter)
        assertEquals(250L, aAfter["c1"]) // c1: max(100,250)=250
        assertEquals(300L, aAfter["c2"]) // c2: max(300,200)=300
    }

    @Test
    fun `幂等：重复合并同一份进度不再产生更新`() {
        val remote = listOf(p("c1", 200))
        val local = mapOf("c1" to 200L)
        assertTrue(mergeConsolidationProgresses(remote, local).isEmpty())
    }

    @Test
    fun `新摘要字段带默认值兼容旧包（空consolidations）`() {
        val old = AuxSummaryDto(configFingerprint = "f", memories = emptyList(), skills = emptyList())
        assertTrue(old.consolidations.isEmpty())
    }
}
