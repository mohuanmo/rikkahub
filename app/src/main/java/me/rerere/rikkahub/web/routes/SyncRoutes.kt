package me.rerere.rikkahub.web.routes

import android.util.Base64
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.ApplicationCall
import io.ktor.server.request.receive
import io.ktor.server.response.respond
import io.ktor.server.routing.Route
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.route
import io.ktor.server.sse.heartbeat
import io.ktor.server.sse.sse
import kotlinx.coroutines.flow.takeWhile
import kotlinx.serialization.Serializable
import me.rerere.rikkahub.data.db.entity.SyncEventEntity
import me.rerere.rikkahub.data.sync.p2p.SyncCrypto
import me.rerere.rikkahub.data.sync.p2p.SyncPairingStore
import me.rerere.rikkahub.data.sync.p2p.requirePairing
import me.rerere.rikkahub.data.sync.p2p.SyncRepository
import me.rerere.rikkahub.data.sync.p2p.SyncWire
import me.rerere.rikkahub.utils.JsonInstant
import me.rerere.rikkahub.web.BadRequestException
import java.nio.charset.StandardCharsets
import kotlin.time.Duration.Companion.seconds

/**
 * 双设备同步 HTTP API。
 *
 * - GET  /sync/events?epoch=&after=&limit=  -> 按 (epoch, afterSeq) 增量回放
 * - POST /sync/push                          -> 接收对端事件批次（幂等 + 沙箱二次校验）
 * - POST /sync/push/urgent                   -> 用户问题直推快速通道（免检测，立即上屏）
 * - POST /sync/push/live                     -> HTTP 分段兜底：SSE 未连时逐字/工具/控制事件
 * - GET  /sync/stream                        -> SSE 长连接：窗口期回放 + 实时增量
 * - POST /sync/ack                           -> 上报 ACK 游标
 * - GET  /sync/heartbeat                     -> 心跳探测
 *
 * 挂载到独立同步服务时传入 [pairing] 启用 HMAC 配对鉴权；
 * 挂载到 WebServer（已有 JWT）时传 null，沿用 Web 自身鉴权。
 */
fun Route.syncRoutes(
    repository: SyncRepository,
    pairing: SyncPairingStore? = null,
    /** B 端免检测快速通道：A 发送用户问题时直推，收到即落会话 UI，不走对账预拉。 */
    onUrgentUserMessage: suspend (
        conversationId: String,
        messageId: String,
        nodeId: String,
        createdAt: String,
        text: String,
        assistantId: String,
    ) -> Boolean = { _, _, _, _, _, _ -> false },
) {
    suspend fun ApplicationCall.guard(): Boolean = pairing == null || requirePairing(pairing)

    route("/sync") {
        get("/events") {
            if (!call.guard()) return@get
            val epoch = call.request.queryParameters["epoch"]?.toIntOrNull()
                ?: throw BadRequestException("missing epoch")
            val after = call.request.queryParameters["after"]?.toLongOrNull()
                ?: throw BadRequestException("missing after")
            val limit = call.request.queryParameters["limit"]?.toIntOrNull()?.coerceIn(1, 1000) ?: 500
            val events = repository.pullAfter(epoch, after, limit)
            SyncWire.respondAuto(call, SyncEventsResponse(epoch = epoch, events = events.map { it.toDto() }), SyncEventsResponse.serializer(), pairing)
        }

        /**
         * 实时流端点：先按 (epoch, after) 回放窗口期事件，再持续推送本机新落库事件。
         *
         * 解决「SSE 建立前服务器已开始推 token」的窗口期：事件在 A 端一律先落本地日志，
         * B 端连上时带上自己的游标 after，这里先把 after 之后的历史按序回放补齐，
         * 再订阅 localEvents 推实时增量。回放事件带原始 (epoch,seq,sessionId)，
         * B 端 insert IGNORE 幂等，重复也不会重复上屏。
         *
         * 每帧是 AES-GCM 密文的 Base64（SSE 只能传文本），AAD 绑定本次 GET 的 stamp，
         * 密文挪到别的连接无法解密。
         */
        get("/stream") {
            // 该端点仅供独立同步服务（已配对）使用；WebServer 复用时不启用
            val streamPairing = pairing ?: return@get
            if (!call.guard()) return@get
            val after = call.request.queryParameters["after"]?.toLongOrNull() ?: 0L
            // epoch 用服务端自己的：客户端不知道对端本地日志的 epoch，猜错会漏回放。
            // 故障接管切 epoch 时由 takeover 的全量对账兜底，SSE 层不追求跨 epoch 连续。
            val epoch = repository.currentEpoch()
            val stamp = SyncWire.stampOf(call)
            val secret = streamPairing.paired()?.secret ?: return@get
            val key = SyncCrypto.keyOf(secret)
            val aad = stamp.aad()

            fun sealEvent(entity: SyncEventEntity): String {
                val json = JsonInstant.encodeToString(SyncEventDto.serializer(), entity.toDto())
                val wire = SyncCrypto.seal(key, json.toByteArray(StandardCharsets.UTF_8), aad)
                return Base64.encodeToString(wire, Base64.NO_WRAP)
            }

            sse {
                // 标记有对端订阅本机 SSE：A 端实时推送据此选择 SSE 或 HTTP 兜底
                repository.sseSubscriberJoined()
                try {
                    heartbeat { period = 15.seconds }
                    // 1) 窗口期回放：连上瞬间把游标之后已落库的历史按序补发
                    val backlog = repository.pullAfter(epoch, after, limit = 1000)
                    var lastSeq = after
                    backlog.forEach { entity ->
                        send(data = sealEvent(entity))
                        lastSeq = maxOf(lastSeq, entity.seq)
                    }
                    // 2) 实时流：只推回放之后新增的事件，避免与回放重叠（seq 去重双保险）
                    repository.localEvents
                        .takeWhile { it.epoch == epoch }
                        .collect { entity ->
                            if (entity.seq > lastSeq) {
                                send(data = sealEvent(entity))
                                lastSeq = entity.seq
                            }
                        }
                } finally {
                    // 连接断开（正常关闭/异常/对端离线）都要释放计数，
                    // 否则 A 端误以为 SSE 一直可用，HTTP 兜底永不触发。
                    repository.sseSubscriberLeft()
                }
            }
        }

        post("/push") {
            if (!call.guard()) return@post
            val request = SyncWire.receiveAuto<SyncPushRequest>(call, SyncPushRequest.serializer(), pairing)
            if (request.events.isEmpty()) {
                SyncWire.respondAuto(call, SyncPushResult(accepted = 0, cursor = 0L), SyncPushResult.serializer(), pairing)
                return@post
            }
            // cursor 覆盖整批，包含被沙箱闸门拒绝的事件，避免同一批被无限重推
            val result = repository.applyIncomingDetailed(request.events.map { it.toEntity() })
            SyncWire.respondAuto(
                call,
                SyncPushResult(accepted = result.accepted, cursor = result.cursor),
                SyncPushResult.serializer(),
                pairing,
            )
        }

        /**
         * 用户问题直推快速通道：A 点发送的瞬间主动推一条，B 收到立即落 USER 节点上屏。
         * 与 /push 的区别：不写同步日志、不触发对账预拉/节流检测，只做一次幂等会话应用。
         * 后续 token 仍走 SSE；这条端点只解决「用户问题先显示」与 SSE 建连前的窗口期。
         */
        post("/push/urgent") {
            if (!call.guard()) return@post
            val request = SyncWire.receiveAuto<UrgentUserRequest>(call, UrgentUserRequest.serializer(), pairing)
            val applied = runCatching {
                onUrgentUserMessage(
                    request.conversationId,
                    request.messageId,
                    request.nodeId,
                    request.createdAt,
                    request.text,
                    request.assistantId,
                )
            }.getOrDefault(false)
            SyncWire.respondAuto(call, SyncPushResult(accepted = if (applied) 1 else 0), SyncPushResult.serializer(), pairing)
        }

        /**
         * HTTP 分段兜底通道：SSE 未建立时，A 端把逐字增量/工具/控制事件按批次 POST 到这里。
         *
         * 与 [post]/push 的处理完全复用（同一套幂等落库 + onIncomingEvents 消费）：
         * 事件带 (epoch,seq,sessionId) 唯一索引，SSE 与 HTTP 双发也只应用一次；
         * thinking/answer 靠 messageId+eventType+seq 再去重一次，双通道不会重复上屏。
         * 独立端点只为可观测（SSE 主通道 vs HTTP 兜底），不引入新的语义。
         */
        post("/push/live") {
            if (!call.guard()) return@post
            val request = SyncWire.receiveAuto<SyncPushRequest>(call, SyncPushRequest.serializer(), pairing)
            if (request.events.isEmpty()) {
                SyncWire.respondAuto(call, SyncPushResult(accepted = 0, cursor = 0L), SyncPushResult.serializer(), pairing)
                return@post
            }
            val result = repository.applyIncomingDetailed(request.events.map { it.toEntity() })
            SyncWire.respondAuto(
                call,
                SyncPushResult(accepted = result.accepted, cursor = result.cursor),
                SyncPushResult.serializer(),
                pairing,
            )
        }

        post("/ack") {
            if (!call.guard()) return@post
            val request = SyncWire.receiveAuto<SyncAckRequest>(call, SyncAckRequest.serializer(), pairing)
            repository.ack(request.peerId, request.epoch, request.ackedSeq)
            SyncWire.respondAuto(call, SyncAckResult(ok = true), SyncAckResult.serializer(), pairing)
        }

        get("/heartbeat") {
            if (!call.guard()) return@get
            SyncWire.respondAuto(call, SyncHeartbeatResponse(epoch = repository.currentEpoch()), SyncHeartbeatResponse.serializer(), pairing)
        }
    }
}

@Serializable
data class SyncEventsResponse(
    val epoch: Int,
    val events: List<SyncEventDto>,
)

@Serializable
data class SyncEventDto(
    val epoch: Int,
    val seq: Long,
    val sessionId: String,
    val kind: String,
    val payload: String,
    val device: String,
    val path: String = "",
    val sandbox: Boolean = false,
    val ts: Long = 0L,
)

@Serializable
data class SyncPushRequest(val events: List<SyncEventDto>)

/** A 直推的用户问题包：字段与 realtime EVENT_USER 一一对应，走单独的免检测端点。 */
@Serializable
data class UrgentUserRequest(
    val conversationId: String,
    val messageId: String,
    val nodeId: String,
    val createdAt: String,
    val text: String,
    val assistantId: String,
)

@Serializable
data class SyncPushResult(val accepted: Int, val cursor: Long = 0L)

@Serializable
data class SyncAckRequest(val peerId: String, val epoch: Int, val ackedSeq: Long)

@Serializable
data class SyncAckResult(val ok: Boolean)

@Serializable
data class SyncHeartbeatResponse(val epoch: Int)

private fun SyncEventEntity.toDto() = SyncEventDto(
    epoch = epoch,
    seq = seq,
    sessionId = sessionId,
    kind = kind,
    payload = payload,
    device = device,
    path = path,
    sandbox = sandbox,
    ts = ts,
)

private fun SyncEventDto.toEntity() = SyncEventEntity(
    epoch = epoch,
    seq = seq,
    sessionId = sessionId,
    kind = kind,
    payload = payload,
    device = device,
    path = path,
    sandbox = sandbox,
    ts = ts,
)
