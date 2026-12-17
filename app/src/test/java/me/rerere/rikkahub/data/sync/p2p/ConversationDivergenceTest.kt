package me.rerere.rikkahub.data.sync.p2p

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class ConversationDivergenceTest {
    private fun fp(id: String, value: String = "v") = MsgFp(id, value)

    @Test
    fun `完全一致返回 inSync`() {
        val list = listOf(fp("a"), fp("b"), fp("c"))
        val d = ConversationDivergence.firstDivergence(list, listOf(fp("a"), fp("b"), fp("c")))
        assertTrue(d.inSync)
        assertEquals(-1, d.commonPrefix)
        assertTrue(d.pullIds.isEmpty())
        assertTrue(d.pushIds.isEmpty())
    }

    @Test
    fun `本地尾部多一条则推送`() {
        val d = ConversationDivergence.firstDivergence(
            listOf(fp("a"), fp("b"), fp("c")),
            listOf(fp("a"), fp("b")),
        )
        assertFalse(d.inSync)
        assertEquals(2, d.commonPrefix)
        assertEquals(listOf("c"), d.pushIds)
        assertTrue(d.pullIds.isEmpty())
    }

    @Test
    fun `对端尾部多一条则拉取`() {
        val d = ConversationDivergence.firstDivergence(
            listOf(fp("a"), fp("b")),
            listOf(fp("a"), fp("b"), fp("c")),
        )
        assertFalse(d.inSync)
        assertEquals(2, d.commonPrefix)
        assertEquals(listOf("c"), d.pullIds)
        assertTrue(d.pushIds.isEmpty())
    }

    @Test
    fun `中间正文不同从分歧点起双向补发`() {
        val d = ConversationDivergence.firstDivergence(
            listOf(fp("a", "1"), fp("b", "OLD"), fp("c", "3")),
            listOf(fp("a", "1"), fp("b", "NEW"), fp("c", "3")),
        )
        assertFalse(d.inSync)
        assertEquals(1, d.commonPrefix)
        assertEquals(listOf("b"), d.pullIds)
        assertEquals(listOf("b"), d.pushIds)
    }

    @Test
    fun `stableTail 排除正在生成和最后用户消息`() {
        data class M(val text: String, val unfinishedAssistant: Boolean, val user: Boolean)
        val msgs = listOf(
            M("q1", false, true),
            M("a1", false, false),
            M("q2", false, true),
            M("a2-streaming", true, false),
        )
        val stable = ConversationDivergence.stableTail(
            msgs,
            isUnfinishedAssistant = { it.unfinishedAssistant },
            isUser = { it.user },
        )
        // 丢掉 streaming 助手，再丢掉 q2（最后一条用户消息），剩 q1/a1
        assertEquals(listOf("q1", "a1"), stable.map { it.text })
    }

    @Test
    fun `stableTail 稳定区为空时返回空`() {
        data class M(val user: Boolean)
        assertEquals(
            0,
            ConversationDivergence.stableTail(
                listOf(M(true)),
                isUnfinishedAssistant = { false },
                isUser = { it.user },
            ).size,
        )
    }
}
