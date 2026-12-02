package me.rerere.rikkahub.data.sync.p2p

import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.fail
import org.junit.Test

class SyncCryptoTest {
    private val key = ByteArray(32) { it.toByte() }
    private val otherKey = ByteArray(32) { (it + 1).toByte() }
    private val ts = 1_700_000_000_000L
    private val nonce = "nonce-1"
    private val deviceId = "dev-A"
    private val aad = SyncCrypto.aad("POST", "/sync/push", ts, nonce, deviceId)

    @Test
    fun `seal open round trip for empty small and large payloads`() {
        val payloads = listOf(
            ByteArray(0),
            "hello 双设备同步".toByteArray(Charsets.UTF_8),
            ByteArray(4_096) { (it % 251).toByte() },
            ByteArray(200_000) { (it % 251).toByte() },
        )

        payloads.forEach { plain ->
            val wire = SyncCrypto.seal(key, plain, aad)
            // [version:1][nonce:12][ciphertext:N][tag:16]
            assertEquals(plain.size + 29, wire.size)
            assertArrayEquals(plain, SyncCrypto.open(key, wire, aad))
        }
    }

    @Test
    fun `same plaintext produces different wire due to random nonce`() {
        val plain = "same payload".toByteArray(Charsets.UTF_8)
        val first = SyncCrypto.seal(key, plain, aad)
        val second = SyncCrypto.seal(key, plain, aad)

        assertFalse(first.contentEquals(second))
        assertArrayEquals(plain, SyncCrypto.open(key, first, aad))
        assertArrayEquals(plain, SyncCrypto.open(key, second, aad))
    }

    @Test
    fun `tampered ciphertext is rejected`() {
        val wire = SyncCrypto.seal(key, "important payload".toByteArray(Charsets.UTF_8), aad)
        wire[20] = (wire[20].toInt() xor 1).toByte()

        assertCipherReject { SyncCrypto.open(key, wire, aad) }
    }

    @Test
    fun `wire from another request aad is rejected`() {
        val wire = SyncCrypto.seal(key, "important payload".toByteArray(Charsets.UTF_8), aad)
        val wrongAad = SyncCrypto.aad("POST", "/sync/push", ts + 1, nonce, deviceId)

        assertCipherReject { SyncCrypto.open(key, wire, wrongAad) }
    }

    @Test
    fun `wrong key is rejected`() {
        val wire = SyncCrypto.seal(key, "important payload".toByteArray(Charsets.UTF_8), aad)

        assertCipherReject { SyncCrypto.open(otherKey, wire, aad) }
    }

    @Test
    fun `short wire and unsupported version are rejected`() {
        assertCipherReject { SyncCrypto.open(key, byteArrayOf(1, 2, 3), aad) }

        val wire = SyncCrypto.seal(key, "x".toByteArray(Charsets.UTF_8), aad)
        wire[0] = 2
        assertCipherReject { SyncCrypto.open(key, wire, aad) }
    }

    @Test
    fun `aad binds all request identity fields`() {
        val base = SyncCrypto.aad("POST", "/sync/push", ts, nonce, deviceId)

        assertFalse(base.contentEquals(SyncCrypto.aad("GET", "/sync/push", ts, nonce, deviceId)))
        assertFalse(base.contentEquals(SyncCrypto.aad("POST", "/sync/events", ts, nonce, deviceId)))
        assertFalse(base.contentEquals(SyncCrypto.aad("POST", "/sync/push", ts + 1, nonce, deviceId)))
        assertFalse(base.contentEquals(SyncCrypto.aad("POST", "/sync/push", ts, "nonce-2", deviceId)))
        assertFalse(base.contentEquals(SyncCrypto.aad("POST", "/sync/push", ts, nonce, "dev-B")))
    }

    private fun assertCipherReject(block: () -> Unit) {
        try {
            block()
            fail("expected cipher rejection")
        } catch (_: Exception) {
            // AEAD 校验失败、版本错误、长度不足都应抛异常，统一视为通过
        }
    }
}
