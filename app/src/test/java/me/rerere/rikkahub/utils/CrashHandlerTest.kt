package me.rerere.rikkahub.utils

import org.junit.Assert.assertTrue
import org.junit.Test

class CrashHandlerTest {
    @Test
    fun `formatted stack trace keeps thread name and root cause`() {
        val cause = IllegalStateException("root cause from test")
        val throwable = RuntimeException("wrapper", cause)

        val formatted = CrashHandler.formatStackTrace("main", throwable)

        assertTrue(formatted.contains("Thread: main"))
        assertTrue(formatted.contains("java.lang.RuntimeException: wrapper"))
        assertTrue(formatted.contains("root cause from test"))
    }

    @Test
    fun `formatted stack trace is truncated to max length`() {
        val throwable = RuntimeException("x".repeat(20_000))
        val max = 1_000

        val formatted = CrashHandler.formatStackTrace("main", throwable, max)

        assertTrue(formatted.length == max)
        assertTrue(formatted.startsWith("Thread: main"))
    }
}
