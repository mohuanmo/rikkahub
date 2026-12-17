package me.rerere.rikkahub.web.routes

import io.ktor.http.HttpStatusCode
import io.ktor.server.application.ApplicationCall
import io.ktor.server.response.respond
import io.ktor.server.routing.Route
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.route
import kotlinx.serialization.Serializable
import me.rerere.rikkahub.data.sync.p2p.AuxSummaryDto
import me.rerere.rikkahub.data.sync.p2p.ConfigEnvelopeDto
import me.rerere.rikkahub.data.sync.p2p.ConversationProbe
import me.rerere.rikkahub.data.sync.p2p.ConversationChunkDto
import me.rerere.rikkahub.data.sync.p2p.ConversationDiffDto
import me.rerere.rikkahub.data.sync.p2p.ConversationMetaDto
import me.rerere.rikkahub.data.sync.p2p.ConversationSummaryDto
import me.rerere.rikkahub.data.sync.p2p.MemorySummariesResponse
import me.rerere.rikkahub.data.sync.p2p.MemorySyncDto
import me.rerere.rikkahub.data.sync.p2p.MergeAck
import me.rerere.rikkahub.data.sync.p2p.MessagePayloadDto
import me.rerere.rikkahub.data.sync.p2p.MessageSummariesResponse
import me.rerere.rikkahub.data.sync.p2p.NodePayloadDto
import me.rerere.rikkahub.data.sync.p2p.NodeSummariesResponse
import me.rerere.rikkahub.data.sync.p2p.SkillSummariesResponse
import me.rerere.rikkahub.data.sync.p2p.SkillSyncDto
import me.rerere.rikkahub.data.sync.p2p.SyncAuxService
import me.rerere.rikkahub.data.sync.p2p.SyncMergeService
import me.rerere.rikkahub.data.sync.p2p.SyncPairingStore
import me.rerere.rikkahub.data.sync.p2p.SyncStatus
import me.rerere.rikkahub.data.sync.p2p.SyncWire
import me.rerere.rikkahub.data.sync.p2p.requirePairing
import me.rerere.rikkahub.web.BadRequestException

/**
 * 双设备同步 v2 API：摘要对账 + 分块传输 + 合并 + 状态。
 *
 * - GET  /api/sync/v2/summary                 本机对话摘要表（id/名称/时间戳/指纹/体量）
 * - POST /api/sync/v2/diff                    提交对端摘要，返回四类差异
 * - GET  /api/sync/v2/chunk?id=&index=&size=  取某对话的一个分块
 * - GET  /api/sync/v2/chunk-count?id=         取某对话总分块数
 * - POST /api/sync/v2/merge                   提交分块（幂等累积，到齐后合并落库）
 * - GET  /api/sync/v2/status                  连接状态（peer/心跳/epoch/统计）
 */
fun Route.syncV2Routes(
    mergeService: SyncMergeService,
    auxService: SyncAuxService,
    statusProvider: () -> SyncStatus,
    pairing: SyncPairingStore? = null,
    onKick: () -> Unit = {},
) {
    suspend fun ApplicationCall.guard(): Boolean = pairing == null || requirePairing(pairing)

    route("/sync/v2") {
        get("/summary") {
            if (!call.guard()) return@get
            SyncWire.respondAuto(call, SummaryResponse(mergeService.localSummaries()), SummaryResponse.serializer(), pairing)
        }

        post("/diff") {
            if (!call.guard()) return@post
            val request = SyncWire.receiveAuto<DiffRequestDto>(call, DiffRequestDto.serializer(), pairing)
            val diffs = mergeService.diffWithRemote(request.summaries)
            SyncWire.respondAuto(call, DiffResponseDto(diffs), DiffResponseDto.serializer(), pairing)
        }

        get("/chunk") {
            if (!call.guard()) return@get
            val id = call.request.queryParameters["id"]
                ?: throw BadRequestException("missing id")
            val index = call.request.queryParameters["index"]?.toIntOrNull() ?: 0
            val size = call.request.queryParameters["size"]?.toIntOrNull()?.coerceIn(1, 200) ?: 50
            val chunk = mergeService.chunkOf(id, index, size)
            if (chunk == null) call.respond(HttpStatusCode.NotFound)
            else SyncWire.respondAuto(call, chunk, ConversationChunkDto.serializer(), pairing)
        }

        get("/chunk-count") {
            if (!call.guard()) return@get
            val id = call.request.queryParameters["id"]
                ?: throw BadRequestException("missing id")
            val size = call.request.queryParameters["size"]?.toIntOrNull()?.coerceIn(1, 200) ?: 50
            SyncWire.respondAuto(call, ChunkCountResponse(mergeService.chunkCountOf(id, size)), ChunkCountResponse.serializer(), pairing)
        }

        get("/meta") {
            if (!call.guard()) return@get
            val id = call.request.queryParameters["id"]
                ?: throw BadRequestException("missing id")
            val meta = mergeService.metaPayload(id)
            if (meta == null) call.respond(HttpStatusCode.NotFound)
            else SyncWire.respondAuto(call, meta, ConversationMetaDto.serializer(), pairing)
        }

        post("/meta") {
            if (!call.guard()) return@post
            val body = SyncWire.receiveAuto<ConversationMetaDto>(call, ConversationMetaDto.serializer(), pairing)
            val ack = mergeService.applyMetaPayload(body, body.deviceName.ifBlank { "peer" })
            SyncWire.respondAuto(call, ack, MergeAck.serializer(), pairing)
        }

        get("/node-summaries") {
            if (!call.guard()) return@get
            val id = call.request.queryParameters["id"]
                ?: throw BadRequestException("missing id")
            SyncWire.respondAuto(call, mergeService.nodeSummaries(id), NodeSummariesResponse.serializer(), pairing)
        }

        get("/message-summaries") {
            if (!call.guard()) return@get
            val id = call.request.queryParameters["id"]
                ?: throw BadRequestException("missing id")
            val nodeId = call.request.queryParameters["nodeId"]
                ?: throw BadRequestException("missing nodeId")
            SyncWire.respondAuto(call, mergeService.messageSummaries(id, nodeId), MessageSummariesResponse.serializer(), pairing)
        }

        get("/node") {
            if (!call.guard()) return@get
            val id = call.request.queryParameters["id"]
                ?: throw BadRequestException("missing id")
            val nodeId = call.request.queryParameters["nodeId"]
                ?: throw BadRequestException("missing nodeId")
            val node = mergeService.nodePayload(id, nodeId)
            if (node == null) call.respond(HttpStatusCode.NotFound)
            else SyncWire.respondAuto(call, node, NodePayloadDto.serializer(), pairing)
        }

        get("/message") {
            if (!call.guard()) return@get
            val id = call.request.queryParameters["id"]
                ?: throw BadRequestException("missing id")
            val nodeId = call.request.queryParameters["nodeId"]
                ?: throw BadRequestException("missing nodeId")
            val messageId = call.request.queryParameters["messageId"]
                ?: throw BadRequestException("missing messageId")
            val message = mergeService.messagePayload(id, nodeId, messageId)
            if (message == null) call.respond(HttpStatusCode.NotFound)
            else SyncWire.respondAuto(call, message, MessagePayloadDto.serializer(), pairing)
        }

        post("/merge-node") {
            if (!call.guard()) return@post
            val body = SyncWire.receiveAuto<NodePayloadDto>(call, NodePayloadDto.serializer(), pairing)
            val ack = mergeService.applyNodePayload(body, body.meta.deviceName.ifBlank { "peer" })
            SyncWire.respondAuto(call, ack, MergeAck.serializer(), pairing)
        }

        post("/merge-message") {
            if (!call.guard()) return@post
            val body = SyncWire.receiveAuto<MessagePayloadDto>(call, MessagePayloadDto.serializer(), pairing)
            val ack = mergeService.applyMessagePayload(body, body.meta.deviceName.ifBlank { "peer" })
            SyncWire.respondAuto(call, ack, MergeAck.serializer(), pairing)
        }

        post("/merge") {
            if (!call.guard()) return@post
            val body = SyncWire.receiveAuto<MergeRequestDto>(call, MergeRequestDto.serializer(), pairing)
            val ack = mergeService.acceptChunk(body.chunk, body.senderName)
            if (ack.ok) SyncWire.respondAuto(call, ack, MergeAck.serializer(), pairing)
            else call.respond(HttpStatusCode.InternalServerError)
        }

        get("/aux/summary") {
            if (!call.guard()) return@get
            SyncWire.respondAuto(call, auxService.summary(), AuxSummaryDto.serializer(), pairing)
        }

        get("/aux/config") {
            if (!call.guard()) return@get
            SyncWire.respondAuto(call, auxService.configEnvelope(), ConfigEnvelopeDto.serializer(), pairing)
        }

        post("/aux/config") {
            if (!call.guard()) return@post
            val body = SyncWire.receiveAuto<ConfigEnvelopeDto>(call, ConfigEnvelopeDto.serializer(), pairing)
            val ok = auxService.applyConfig(body)
            SyncWire.respondAuto(call, AuxApplyResult(ok), AuxApplyResult.serializer(), pairing)
        }

        get("/aux/memory") {
            if (!call.guard()) return@get
            val assistantId = call.request.queryParameters["assistantId"]
                ?: throw BadRequestException("missing assistantId")
            val path = call.request.queryParameters["path"]
                ?: throw BadRequestException("missing path")
            val file = auxService.memoryFile(assistantId, path)
            if (file == null) call.respond(HttpStatusCode.NotFound)
            else SyncWire.respondAuto(call, file, MemorySyncDto.serializer(), pairing)
        }

        post("/aux/memory") {
            if (!call.guard()) return@post
            val body = SyncWire.receiveAuto<MemorySyncDto>(call, MemorySyncDto.serializer(), pairing)
            val ok = auxService.applyMemory(body)
            SyncWire.respondAuto(call, AuxApplyResult(ok), AuxApplyResult.serializer(), pairing)
        }

        get("/aux/memory-summaries") {
            if (!call.guard()) return@get
            SyncWire.respondAuto(call, auxService.memorySummaries(), MemorySummariesResponse.serializer(), pairing)
        }

        get("/aux/skill") {
            if (!call.guard()) return@get
            val path = call.request.queryParameters["path"]
                ?: throw BadRequestException("missing path")
            val file = auxService.skillFile(path)
            if (file == null) call.respond(HttpStatusCode.NotFound)
            else SyncWire.respondAuto(call, file, SkillSyncDto.serializer(), pairing)
        }

        post("/aux/skill") {
            if (!call.guard()) return@post
            val body = SyncWire.receiveAuto<SkillSyncDto>(call, SkillSyncDto.serializer(), pairing)
            val ok = auxService.applySkill(body)
            SyncWire.respondAuto(call, AuxApplyResult(ok), AuxApplyResult.serializer(), pairing)
        }

        get("/aux/skill-summaries") {
            if (!call.guard()) return@get
            SyncWire.respondAuto(call, auxService.skillSummaries(), SkillSummariesResponse.serializer(), pairing)
        }

        // 单对话主动刷新：对端返回当前对话的稳定消息指纹序列（退避比对第一步）
        post("/probe") {
            if (!call.guard()) return@post
            val request = SyncWire.receiveAuto<ConversationProbe>(call, ConversationProbe.serializer(), pairing)
            val probe = mergeService.conversationProbe(request.conversationId)
            SyncWire.respondAuto(call, probe, ConversationProbe.serializer(), pairing)
        }

        // 接收对端 probe，本端算出退避差异（pullIds/pushIds）
        post("/probe/compare") {
            if (!call.guard()) return@post
            val request = SyncWire.receiveAuto<ConversationProbe>(call, ConversationProbe.serializer(), pairing)
            val result = mergeService.compareProbe(request)
            SyncWire.respondAuto(call, result, me.rerere.rikkahub.data.sync.p2p.ProbeResult.serializer(), pairing)
        }

        // 非发起端手动同步时只请求对端发起一轮对账，不自己重复拉全量
        post("/reconcile/kick") {
            if (!call.guard()) return@post
            onKick()
            SyncWire.respondAuto(call, AuxApplyResult(true), AuxApplyResult.serializer(), pairing)
        }

        get("/status") {
            if (!call.guard()) return@get
            val s = statusProvider().state.value
            SyncWire.respondAuto(call,
                StatusResponseDto(
                    enabled = s.enabled,
                    discoveryStarted = s.discoveryStarted,
                    selfName = s.selfName,
                    selfId = s.selfId,
                    selfPort = s.selfPort,
                    peers = s.peers.map { PeerDto(it.name, it.deviceId, it.address, it.port, it.lastSeen) },
                    paired = s.paired,
                    pairedPeerName = s.pairedPeerName,
                    pairedPeerId = s.pairedPeerId,
                    peerAlive = s.peerAlive,
                    epoch = s.epoch,
                    isActive = s.isActive,
                    heartbeatStatus = s.heartbeatStatus,
                    syncing = s.syncing,
                    progressPercent = s.progress.percent,
                    diffs = s.diffs.map {
                        DiffViewDto(it.conversationId, it.title, it.kind.name, it.updateAt, it.nodeCount)
                    },
                    conversationsMerged = s.stats.conversationsMerged,
                    chunksTransferred = s.stats.chunksTransferred,
                    streamEventsPushed = s.stats.streamEventsPushed,
                    lastSyncAt = s.stats.lastSyncAt,
                    lastError = s.stats.lastError,
                ),
                StatusResponseDto.serializer(),
                pairing,
            )
        }
    }
}

@Serializable data class SummaryResponse(val summaries: List<ConversationSummaryDto>)
@Serializable data class DiffRequestDto(val summaries: List<ConversationSummaryDto>)
@Serializable data class DiffResponseDto(val diffs: List<ConversationDiffDto>)
@Serializable data class ChunkCountResponse(val count: Int)
@Serializable data class MergeRequestDto(val chunk: ConversationChunkDto, val senderName: String)
@Serializable data class AuxApplyResult(val ok: Boolean)

@Serializable
data class PeerDto(val name: String, val deviceId: String, val address: String, val port: Int, val lastSeen: Long)

@Serializable
data class DiffViewDto(
    val conversationId: String,
    val title: String,
    val kind: String,
    val updateAt: Long,
    val nodeCount: Int,
)

@Serializable
data class StatusResponseDto(
    val enabled: Boolean,
    val discoveryStarted: Boolean,
    val selfName: String,
    val selfId: String,
    val selfPort: Int,
    val peers: List<PeerDto>,
    val paired: Boolean?,
    val pairedPeerName: String,
    val pairedPeerId: String,
    val peerAlive: Boolean,
    val epoch: Int,
    val isActive: Boolean,
    val heartbeatStatus: String,
    val syncing: Boolean,
    val progressPercent: Int = 0,
    val diffs: List<DiffViewDto>,
    val conversationsMerged: Long,
    val chunksTransferred: Long,
    val streamEventsPushed: Long,
    val lastSyncAt: Long,
    val lastError: String,
)
