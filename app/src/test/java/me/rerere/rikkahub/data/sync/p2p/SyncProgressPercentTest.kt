package me.rerere.rikkahub.data.sync.p2p

import org.junit.Assert.assertEquals
import org.junit.Test

class SyncProgressPercentTest {
    @Test
    fun `阶段映射到整轮百分比`() {
        assertEquals(0, syncProgressPercent(SyncStatus.SyncPhase.IDLE, 0, 0, 0))
        assertEquals(5, syncProgressPercent(SyncStatus.SyncPhase.SUMMARY, 0, 1, 0))
        assertEquals(10, syncProgressPercent(SyncStatus.SyncPhase.DIFF, 0, 1, 0))
        assertEquals(30, syncProgressPercent(SyncStatus.SyncPhase.PULL, 5, 10, 0))
        assertEquals(85, syncProgressPercent(SyncStatus.SyncPhase.PUSH, 10, 10, 0))
        assertEquals(85, syncProgressPercent(SyncStatus.SyncPhase.VERIFY, 0, 1, 0))
        assertEquals(100, syncProgressPercent(SyncStatus.SyncPhase.DONE, 0, 0, 0))
    }

    @Test
    fun `并发阶段细节交错时百分比不倒退`() {
        assertEquals(60, syncProgressPercent(SyncStatus.SyncPhase.PULL, 0, 10, 60))
        assertEquals(60, syncProgressPercent(SyncStatus.SyncPhase.ERROR, 0, 0, 60))
        assertEquals(0, syncProgressPercent(SyncStatus.SyncPhase.IDLE, 0, 0, 60))
    }
}
