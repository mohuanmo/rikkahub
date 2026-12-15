package me.rerere.rikkahub.data.sync.p2p

import kotlinx.coroutines.delay
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.atomic.AtomicInteger

class SyncParallelTest {
    @Test
    fun `并发执行但不超过上限`() = runTest {
        val active = AtomicInteger(0)
        val peak = AtomicInteger(0)

        val results = (1..12).mapLimited(concurrency = 3) { value ->
            val now = active.incrementAndGet()
            peak.updateAndGet { maxOf(it, now) }
            delay(20)
            active.decrementAndGet()
            value * 2
        }

        assertEquals((1..12).map { it * 2 }, results)
        assertTrue("并发峰值必须受限于 semaphore", peak.get() <= 3)
        assertTrue("确实使用了并发，否则峰值不会大于 1", peak.get() > 1)
    }

    @Test
    fun `单任务失败会取消其余任务且不永久占住许可`() = runTest {
        val active = AtomicInteger(0)

        val failure = runCatching {
            (1..12).mapLimited(concurrency = 2) { value ->
                active.incrementAndGet()
                try {
                    delay(50)
                    if (value == 3) error("boom")
                    value
                } finally {
                    active.decrementAndGet()
                }
            }
        }

        assertTrue(failure.isFailure)
        delay(10)
        assertEquals("失败后不能残留 running 任务", 0, active.get())

        val after = (1..4).mapLimited(concurrency = 2) { it }
        assertEquals(listOf(1, 2, 3, 4), after)
    }
}
