package me.rerere.rikkahub.data.sync.p2p

import android.util.Log
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.launch
import me.rerere.rikkahub.data.db.entity.SyncEventEntity
import me.rerere.rikkahub.service.ChatService
import java.util.concurrent.ConcurrentHashMap
import kotlin.uuid.Uuid

private const val TAG = "SyncEventConsumer"
private const val PREFETCH_COOLDOWN_MS = 1_500L
/** started 之后超过此时长仍未收到 done/finished：视为对端崩溃或事件丢失，兜底允许对账补齐 */
private const val GENERATION_STALE_MS = 120_000L

/**
 * 对端事件消费端：补上「事件只落库、从不应用」的断链。
 *
 * - realtime_event：用户问题作为控制事件先落 USER 节点；thinking/answer 是 provider 原始
 *   token/chunk 增量，B 端按 seq 幂等追加；done/error/tool/status 单独转发，不拆 token。
 * - message_delta：旧版本整段快照 payload，保留兼容。
 * - status：finished/failed/resume 是对端一轮结束。A 端会自己立刻推原文，
 *   B 端延迟一点点做兜底对账；若 A 已推成功，这次对账只会发现已一致。
 * - 如果 B 还没有该 conversation/message（新对话或不同助手），delta 无法直接应用，
 *   就按会话冷却触发一次强制对账，把标题/元数据/消息结构先拉过来，不让流式块永久丢失。
 *
 * 消费全部在 AppScope 上 fire-and-forget，绝不反压接收线程；每条事件最多应用一次
 * （SyncRepository 只对 IGNORE 成功落库的新事件回调）。
 */
class SyncEventConsumer(
    private val chatService: ChatService,
    private val client: SyncClient,
    private val status: SyncStatus,
    private val scope: CoroutineScope,
) {
    /** 同一会话的流式块很密，缺失会话预拉必须有冷却，不能每条 delta 都触发全量对账 */
    private val lastPrefetchAt = ConcurrentHashMap<String, Long>()

    /**
     * A 端明确告知「正在生成」的会话（收到 status=started）到收到 done/finished 之间，
     * B 端应专心应用逐字增量，不能因为某条 delta 暂时应用失败就插一次全量对账——
     * 对账要抢摘要/分块/收敛的往返，正是「消息结束后才整体出现、逐字没上屏」的成因。
     * 这段期间的缺失统一交给 done/finished 的 force 对账兜底；超过 [GENERATION_STALE_MS]
     * 仍未结束说明对端可能崩溃/丢事件，解除抑制让冷却中的预拉继续工作。
     */
    private val remoteGeneratingAt = ConcurrentHashMap<String, Long>()

    private fun isRemoteGenerating(sessionId: String): Boolean {
        val startedAt = remoteGeneratingAt[sessionId] ?: return false
        if (System.currentTimeMillis() - startedAt >= GENERATION_STALE_MS) {
            remoteGeneratingAt.remove(sessionId)
            return false
        }
        return true
    }

    fun attach(repository: SyncRepository) {
        repository.onIncomingEvents = { events -> consume(events) }
    }

    /**
     * 用户问题直推快速通道（A 端 POST /sync/push/urgent 调用）。
     * 与 [consume] 的区别：不写同步日志、不触发对账预拉/节流，直接落 USER 节点上屏。
     * 幂等由 [ChatService.applyRemoteUserMessage] 的 messageId 去重保证，重复推无害。
     */
    suspend fun applyUrgentUserMessage(
        conversationId: String,
        messageId: String,
        nodeId: String,
        createdAt: String,
        text: String,
        assistantId: String,
    ): Boolean {
        val convId = runCatching { Uuid.parse(conversationId) }.getOrNull() ?: return false
        val msgId = runCatching { Uuid.parse(messageId) }.getOrNull() ?: return false
        val node = nodeId.takeIf { it.isNotBlank() }?.let { runCatching { Uuid.parse(it) }.getOrNull() }
        val assistant = assistantId.takeIf { it.isNotBlank() }?.let { runCatching { Uuid.parse(it) }.getOrNull() }
        return chatService.applyRemoteUserMessage(
            conversationId = convId,
            messageId = msgId,
            nodeId = node,
            createdAt = createdAt,
            text = text,
            assistantId = assistant,
        )
    }

    private fun consume(events: List<SyncEventEntity>) {
        // 同步预处理：status=started 必须在任何 token delta 被「是否生成中」判断之前落下标记。
        // 每批事件虽已按 seq 有序到达，但下面的消费体是 scope.launch 异步的，若把标记放进
        // 协程体，started 与后续 delta 属不同协程、调度顺序不保证，delta 可能先判断为
        // 「非生成中」而插一次全量对账——正是要修的逐字被打断问题。这里同步设置即可。
        for (event in events) {
            if (event.kind == SyncMirror.KIND_STATUS && event.payload.startsWith("started")) {
                remoteGeneratingAt[event.sessionId] = System.currentTimeMillis()
            }
        }
        scope.launch {
            var applied = 0
            var terminal = false
            var needPrefetch = false
            for (event in events) {
                when (event.kind) {
                    SyncMirror.KIND_REALTIME_EVENT -> {
                        val realtime = SyncPayloadCodec.decodeRealtimeEvent(event.payload) ?: continue
                        val convId = runCatching { Uuid.parse(realtime.conversationId) }.getOrNull() ?: continue
                        val assistantId = realtime.assistantId.takeIf { it.isNotBlank() }
                            ?.let { runCatching { Uuid.parse(it) }.getOrNull() }
                        val nodeId = realtime.nodeId.takeIf { it.isNotBlank() }
                            ?.let { runCatching { Uuid.parse(it) }.getOrNull() }
                        val accepted = when (realtime.eventType) {
                            SyncPayloadCodec.EVENT_USER, SyncPayloadCodec.EVENT_USER_IMAGE -> {
                                // 正文与图片分两条独立事件到达，都按 messageId 幂等 upsert 到同一条消息：
                                // 先到的先建节点，后到的补正文或补图，任何一条失败都不影响另一条。
                                val msgId = runCatching { Uuid.parse(realtime.messageId) }.getOrNull()
                                    ?: continue
                                chatService.applyRemoteUserMessage(
                                    conversationId = convId,
                                    messageId = msgId,
                                    nodeId = nodeId,
                                    createdAt = realtime.createdAt,
                                    text = realtime.text,
                                    assistantId = assistantId,
                                )
                            }
                            SyncPayloadCodec.EVENT_CHUNK -> {
                                // 原始 StreamChunk：B 端复用 A 端同一个 StreamChunkHandler 还原，
                                // 文本/思考/工具/服务端工具全是原生 part，顺序与 A 端一致，全程无感。
                                val msgId = runCatching { Uuid.parse(realtime.messageId) }.getOrNull()
                                    ?: continue
                                chatService.applyRemoteChunk(
                                    conversationId = convId,
                                    messageId = msgId,
                                    nodeId = nodeId,
                                    createdAt = realtime.createdAt,
                                    streamId = realtime.streamId,
                                    seq = realtime.seq,
                                    text = realtime.text,
                                    assistantId = assistantId,
                                    remoteDevice = event.device,
                                )
                            }
                            SyncPayloadCodec.EVENT_TITLE -> {
                                chatService.applyRemoteTitle(convId, realtime.text, event.device)
                            }
                            SyncPayloadCodec.EVENT_BRANCH -> {
                                val selection = SyncPayloadCodec.decodeBranchText(realtime.text)
                                val branchId = selection?.nodeId?.let { runCatching { Uuid.parse(it) }.getOrNull() }
                                if (selection != null && branchId != null) {
                                    chatService.applyRemoteBranch(
                                        conversationId = convId,
                                        nodeId = branchId,
                                        selectIndex = selection.selectIndex,
                                        ts = selection.ts,
                                        device = selection.device.ifBlank { event.device },
                                    )
                                } else {
                                    true
                                }
                            }
                            SyncPayloadCodec.EVENT_DONE, SyncPayloadCodec.EVENT_ERROR -> {
                                // 控制事件不拆 token；最终一致性靠 finished 后的一次对账验证。
                                remoteGeneratingAt.remove(convId.toString())
                                // 清掉该消息的流式状态机；messageId 为空则按会话整体清理。
                                val msgId = realtime.messageId.takeIf { it.isNotBlank() }
                                    ?.let { runCatching { Uuid.parse(it) }.getOrNull() }
                                chatService.clearRemoteChunkState(msgId)
                                terminal = true
                                true
                            }
                            // 兼容旧包在途的 thinking/answer/tool 事件：text 是纯文本/伪工具 JSON，
                            // 新包不再产生这些类型；这里保留原路径以免旧设备事件丢失。
                            SyncPayloadCodec.EVENT_THINKING, SyncPayloadCodec.EVENT_ANSWER -> {
                                val msgId = runCatching { Uuid.parse(realtime.messageId) }.getOrNull()
                                    ?: continue
                                chatService.applyRemoteTokenDelta(
                                    conversationId = convId,
                                    messageId = msgId,
                                    nodeId = nodeId,
                                    createdAt = realtime.createdAt,
                                    streamId = realtime.streamId,
                                    seq = realtime.seq,
                                    eventType = realtime.eventType,
                                    text = realtime.text,
                                    assistantId = assistantId,
                                )
                            }
                            SyncPayloadCodec.EVENT_TOOL -> true
                            SyncPayloadCodec.EVENT_STATUS -> true
                            else -> true
                        }
                        if (accepted && (realtime.eventType == SyncPayloadCodec.EVENT_USER ||
                                realtime.eventType == SyncPayloadCodec.EVENT_USER_IMAGE ||
                                realtime.eventType == SyncPayloadCodec.EVENT_THINKING ||
                                realtime.eventType == SyncPayloadCodec.EVENT_ANSWER ||
                                realtime.eventType == SyncPayloadCodec.EVENT_CHUNK)
                        ) {
                            applied++
                        }
                        if (!accepted && !isRemoteGenerating(convId.toString())) {
                            // 远端正在逐字生成：这条 delta 暂时应用不了也不插即时对账，
                            // 否则全量对账抢占链路，逐字增量被淹没、只剩结束后的整体刷新。
                            // 结束时的 done/finished force 对账会统一补齐缺失。
                            val now = System.currentTimeMillis()
                            val last = lastPrefetchAt[event.sessionId] ?: 0L
                            if (now - last >= PREFETCH_COOLDOWN_MS) {
                                lastPrefetchAt[event.sessionId] = now
                                needPrefetch = true
                            }
                        }
                    }
                    SyncMirror.KIND_MESSAGE_DELTA -> {
                        val delta = SyncPayloadCodec.decodeMessageDelta(event.payload) ?: continue
                        val convId = runCatching { Uuid.parse(event.sessionId) }.getOrNull() ?: continue
                        val msgId = runCatching { Uuid.parse(delta.messageId) }.getOrNull() ?: continue
                        val nodeId = delta.nodeId?.let { runCatching { Uuid.parse(it) }.getOrNull() }
                        if (chatService.applyRemoteMessageText(convId, msgId, delta.text, nodeId, delta.createdAt)) {
                            applied++
                        } else if (!isRemoteGenerating(convId.toString())) {
                            // B 还没有这条消息：新对话/不同助手场景必须补拉，不能静默丢。
                            // 冷却避免流式期间每条 delta 都打一次全量对账；远端逐字生成期间
                            // 更是只应用增量、不打断，缺失交给结束时的 force 对账兜底。
                            val now = System.currentTimeMillis()
                            val last = lastPrefetchAt[event.sessionId] ?: 0L
                            if (now - last >= PREFETCH_COOLDOWN_MS) {
                                lastPrefetchAt[event.sessionId] = now
                                needPrefetch = true
                            }
                        }
                    }
                    SyncMirror.KIND_STATUS -> {
                        // started 的标记已在 consume 入口同步落下（避免与 delta 的协程竞态）。
                        if (event.payload.startsWith("finished") ||
                            event.payload.startsWith("failed") ||
                            event.payload.startsWith("resume")
                        ) {
                            remoteGeneratingAt.remove(event.sessionId)
                            terminal = true
                        }
                    }
                    SyncMirror.KIND_DELETE_MARK -> {
                        val mark = SyncPayloadCodec.decodeDeleteMark(event.payload) ?: continue
                        status.addDeleteNotice(
                            SyncStatus.DeletedNotice(
                                conversationId = event.sessionId,
                                title = mark.title,
                                deletedAt = mark.deletedAt,
                                fromDevice = event.device,
                            )
                        )
                    }
                }
            }
            if (applied > 0) {
                status.update { s ->
                    s.copy(stats = s.stats.copy(streamEventsApplied = s.stats.streamEventsApplied + applied))
                }
                Log.i(TAG, "applied $applied remote deltas")
            }
            when {
                terminal -> {
                    // A 端 finished 后会自己立刻推最终原文；这里短等做兜底。
                    // 如果 A 已推送成功，这次强制对账只会得到「已一致」，不会重复搬运正文。
                    client.scheduleReconcile(delayMs = 200L, force = true)
                }
                needPrefetch -> client.reconcileNow()
            }
        }
    }
}
