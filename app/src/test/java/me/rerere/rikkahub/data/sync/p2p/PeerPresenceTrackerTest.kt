package me.rerere.rikkahub.data.sync.p2p

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * 心跳去抖回归测试。
 *
 * 复现的问题：同步过程中 mDNS 刷新、对账结果、单次 HTTP 心跳抖动都直接写 peerAlive，
 * 设置页会在“在线/不可达”之间反复跳。修复后 peerAlive 只由连续心跳决定。
 */
class PeerPresenceTrackerTest {
    @Test
    fun `单次失败不会把在线对端打成不可达`() {
        val tracker = PeerPresenceTracker().apply {
            repeat(2) { onProbe(true) }
        }
        assertTrue(tracker.isOnline)

        val changed = tracker.onProbe(false)

        assertFalse("单次失败只是抖动，不应改变在线状态", changed)
        assertTrue(tracker.isOnline)
    }

    @Test
    fun `连续三次失败才判定不可达`() {
        val tracker = PeerPresenceTracker().apply {
            repeat(2) { onProbe(true) }
            onProbe(false)
            onProbe(false)
        }
        assertTrue(tracker.isOnline)

        val changed = tracker.onProbe(false)

        assertTrue(tracker.isOnline.not())
        assertTrue("达到失败阈值必须翻转状态", changed)
    }

    @Test
    fun `单次成功不会把离线对端打成在线`() {
        val tracker = PeerPresenceTracker()

        val changed = tracker.onProbe(true)

        assertFalse("单次成功不足以判定上线", changed)
        assertFalse(tracker.isOnline)
    }

    @Test
    fun `连续两次成功才判定上线`() {
        val tracker = PeerPresenceTracker()

        tracker.onProbe(true)
        val changed = tracker.onProbe(true)

        assertTrue(tracker.isOnline)
        assertTrue("达到成功阈值必须翻转状态", changed)
    }

    @Test
    fun `交替抖动不会反复翻转状态`() {
        val tracker = PeerPresenceTracker().apply {
            repeat(2) { onProbe(true) }
        }

        repeat(10) {
            assertFalse(tracker.onProbe(false))
            assertFalse(tracker.onProbe(true))
        }

        assertTrue("交替失败/成功属于抖动，在线状态必须保持稳定", tracker.isOnline)
    }

    @Test
    fun `reset后回到离线且不会被单次成功唤醒`() {
        val tracker = PeerPresenceTracker().apply {
            repeat(2) { onProbe(true) }
        }
        assertTrue(tracker.isOnline)

        tracker.reset()

        assertFalse(tracker.isOnline)
        assertFalse(tracker.onProbe(true))
    }
}
