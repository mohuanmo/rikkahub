package me.rerere.rikkahub.data.sync.p2p

import io.ktor.client.request.HttpRequestBuilder
import io.ktor.client.request.setBody
import io.ktor.http.ContentType
import io.ktor.http.contentType
import io.ktor.server.application.ApplicationCall
import io.ktor.server.request.httpMethod
import io.ktor.server.request.path
import io.ktor.server.request.receive
import io.ktor.server.response.respond
import io.ktor.server.response.respondBytes
import kotlinx.serialization.KSerializer
import me.rerere.rikkahub.utils.JsonInstant
import java.nio.charset.StandardCharsets

/**
 * 同步 wire 层：JSON <-> AES-GCM 密文的唯一出入口。
 *
 * 「一份数据不复制 n 遍」的落实：
 * - 客户端 [seal]：encodeToString -> UTF-8 -> GCM 一次 doFinal，中间只有一个 ByteArray；
 * - 服务端 [open]/[respond]：receive ByteArray -> GCM 一次 -> decode/encode，不落地、不转 Base64；
 * - 大对话仍按 chunk 分块，每块独立成帧，绝不在内存里拼出整份对话的第二份副本。
 *
 * AAD 绑定 method/path/ts/nonce/deviceId，与 HMAC 签名共用同一身份，
 * 密文挪到别的请求会直接 AEAD 校验失败。
 */
object SyncWire {
    private val OCTET = ContentType.Application.OctetStream

    /** 客户端：把 value 一次性序列化并加密后写入请求体。 */
    fun <T> seal(builder: HttpRequestBuilder, value: T, serializer: KSerializer<T>, stamp: SyncAuth.Stamp, store: SyncPairingStore) {
        val pairing = store.paired() ?: error("not paired")
        val json = JsonInstant.encodeToString(serializer, value)
        val plain = json.toByteArray(StandardCharsets.UTF_8)
        val wire = SyncCrypto.seal(SyncCrypto.keyOf(pairing.secret), plain, stamp.aad())
        builder.contentType(OCTET)
        builder.setBody(wire)
    }

    /** 客户端：解密响应体（AAD 用请求时的 stamp）。 */
    fun <T> decodeResponse(body: ByteArray, serializer: KSerializer<T>, stamp: SyncAuth.Stamp, store: SyncPairingStore): T {
        val pairing = store.paired() ?: error("not paired")
        val plain = SyncCrypto.open(SyncCrypto.keyOf(pairing.secret), body, stamp.aad())
        return JsonInstant.decodeFromString(serializer, String(plain, StandardCharsets.UTF_8))
    }

    /** 服务端：从请求头构造与客户端一致的 stamp。 */
    fun stampOf(call: ApplicationCall): SyncAuth.Stamp = SyncAuth.Stamp(
        method = call.request.httpMethod.value,
        path = call.request.path(),
        ts = call.request.headers[SyncAuth.HEADER_TS]?.toLongOrNull() ?: error("missing ts"),
        nonce = call.request.headers[SyncAuth.HEADER_NONCE] ?: error("missing nonce"),
        deviceId = call.request.headers[SyncAuth.HEADER_DEVICE_ID] ?: error("missing device id"),
    )

    /** 服务端：接收密文、AEAD 校验、一次性反序列化。鉴权已由 guard 完成。 */
    suspend fun <T> open(call: ApplicationCall, serializer: KSerializer<T>, store: SyncPairingStore): T {
        val pairing = store.paired() ?: error("not paired")
        val wire = call.receive<ByteArray>()
        val plain = SyncCrypto.open(SyncCrypto.keyOf(pairing.secret), wire, stampOf(call).aad())
        return JsonInstant.decodeFromString(serializer, String(plain, StandardCharsets.UTF_8))
    }

    /** 服务端：一次性序列化并加密后回写密文体。 */
    suspend fun <T> respond(call: ApplicationCall, value: T, serializer: KSerializer<T>, store: SyncPairingStore) {
        val pairing = store.paired() ?: error("not paired")
        val json = JsonInstant.encodeToString(serializer, value)
        val wire = SyncCrypto.seal(
            SyncCrypto.keyOf(pairing.secret),
            json.toByteArray(StandardCharsets.UTF_8),
            stampOf(call).aad(),
        )
        call.respondBytes(wire, OCTET)
    }

    /**
     * 兼容 WebServer 复用（pairing == null 走 Web 自身 JWT + 明文 ContentNegotiation）；
     * 双设备独立同步服务（pairing != null）走 AES-GCM 密文。
     */
    suspend inline fun <reified T> receiveAuto(call: ApplicationCall, serializer: KSerializer<T>, pairing: SyncPairingStore?): T =
        if (pairing != null) open(call, serializer, pairing) else call.receive<T>()

    suspend inline fun <reified T : Any> respondAuto(
        call: ApplicationCall,
        value: T,
        serializer: KSerializer<T>,
        pairing: SyncPairingStore?,
    ) {
        if (pairing != null) {
            respond(call, value, serializer, pairing)
        } else {
            call.respond(value)
        }
    }
}
