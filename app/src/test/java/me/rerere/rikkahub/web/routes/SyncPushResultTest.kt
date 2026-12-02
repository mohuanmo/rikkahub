package me.rerere.rikkahub.web.routes

import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import me.rerere.rikkahub.utils.JsonInstant
import org.junit.Assert.assertEquals
import org.junit.Test

class SyncPushResultTest {
    @Test
    fun `old peer response without cursor is compatible`() {
        val result = JsonInstant.decodeFromString<SyncPushResult>("""{"accepted":3}""")
        assertEquals(3, result.accepted)
        assertEquals(0L, result.cursor)
    }

    @Test
    fun `cursor survives round trip`() {
        val original = SyncPushResult(accepted = 2, cursor = 128L)
        val decoded = JsonInstant.decodeFromString<SyncPushResult>(JsonInstant.encodeToString(original))
        assertEquals(original, decoded)
    }
}
