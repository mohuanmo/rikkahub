package me.rerere.rikkahub.data.sync.p2p

import android.util.Log
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import me.rerere.rikkahub.data.datastore.SettingsStore

private const val TAG = "SyncMirror"

/**
 * 流式旁路镜像观察者。
 *
 * 在 ChatService 的 AgentEvent 收集处旁路调用，把每个更新写入同步日志。
 * 关键约束（SI-7）：observer 的任何异常都必须吞掉，绝不能影响主生成流程。
 * 只有同步开启时才工作，默认关闭。
 */
class SyncMirror(
    private val repository: SyncRepository,
    private val settingsStore: SettingsStore,
    private val scope: CoroutineScope,
    private val client: SyncClient? = null,
) {
    private data class MirrorEvent(
        val sessionId: String,
        val kind: String,
        val payload: String,
        val path: String = "",
        val afterAppend: (() -> Unit)? = null,
        /** 实时事件：SSE 无订阅时改走 HTTP 分段兜底，避免增量只落库等 3s 对账 */
        val liveFallback: Boolean = false,
    )

    /**
     * 单一有序队列：同一会话内用户问题、token 增量、done 的控制事件必须按入队顺序落库，
     * 否则 B 端可能先看到回答再看到用户问题。一个消费者串行 append，不改变顺序。
     */
    private val queue = Channel<MirrorEvent>(Channel.UNLIMITED)

    init {
        scope.launch(Dispatchers.IO) {
            for (event in queue) {
                val appended = runCatching {
                    repository.append(
                        sessionId = event.sessionId,
                        kind = event.kind,
                        payload = event.payload,
                        path = event.path,
                    )
                }.onFailure { Log.w(TAG, "mirror append ignored", it) }.getOrNull()

                // 双通道分流：SSE 有对端订阅时事件已由 localEvents 实时推送；
                // 无订阅（SSE 未建/已断）时改走 HTTP 分段兜底，避免增量只落库等 3s 对账。
                // 判断放在 append 之后、单消费者串行队列内，顺序与 SSE 一致。
                if (appended != null && event.liveFallback && repository.sseSubscriberCount == 0) {
                    runCatching { client?.pushLiveChunk(appended) }
                        .onFailure { Log.w(TAG, "live fallback push ignored", it) }
                }
                runCatching { event.afterAppend?.invoke() }
                    .onFailure { Log.w(TAG, "mirror afterAppend ignored", it) }
            }
        }
    }

    private fun enabled(): Boolean = runCatching {
        settingsStore.settingsFlow.value.syncEnabled
    }.getOrDefault(false)

    private fun enqueue(event: MirrorEvent) {
        if (!enabled()) return
        val result = queue.trySend(event)
        if (!result.isSuccess) Log.w(TAG, "mirror queue rejected event")
    }

    /**
     * 流式消息块镜像。fire-and-forget，异常不影响主流程。
     *
     * payload 编码为 "messageId\n完整文本快照"：UUID 不含换行，按首个换行切分即可还原；
     * 必须带 messageId，否则对端只收到文本却无法定位到哪一条助手消息。
     * 文本是快照而非增量，对端整段替换，天然幂等、乱序也不累积。
     */
    fun onMessageDelta(
        conversationId: String,
        messageId: String,
        content: String,
        nodeId: String = "",
        createdAt: String = "",
    ) {
        val payload = if (nodeId.isNotBlank() && createdAt.isNotBlank()) {
            SyncPayloadCodec.encodeMessageDeltaV2(messageId, nodeId, createdAt, content)
        } else {
            SyncPayloadCodec.encodeMessageDelta(messageId, content)
        }
        enqueue(MirrorEvent(conversationId, KIND_MESSAGE_DELTA, payload))
    }

    /**
     * 用户问题 / token 增量 / done/error/tool/status 的统一入口。
     *
     * thinking 和 answer 各发各的 [text]，这里是服务端未聚合的 token/chunk 增量；
     * 用户问题先于 token 入队，done/error 等控制事件不会拆成 token。
     */
    fun onRealtimeEvent(
        conversationId: String,
        sessionId: String,
        assistantId: String,
        messageId: String,
        nodeId: String,
        createdAt: String,
        streamId: String,
        seq: Long,
        eventType: String,
        text: String,
    ) {
        val payload = SyncPayloadCodec.encodeRealtimeEvent(
            SyncPayloadCodec.RealtimeEvent(
                sessionId = sessionId,
                assistantId = assistantId,
                conversationId = conversationId,
                messageId = messageId,
                nodeId = nodeId,
                createdAt = createdAt,
                streamId = streamId,
                seq = seq,
                eventType = eventType,
                text = text,
            )
        )
        enqueue(MirrorEvent(conversationId, KIND_REALTIME_EVENT, payload, liveFallback = true))

        // 用户问题：点发送瞬间主动直推 B 免检测端点，让 B 立即上屏，
        // 不等 SSE 建连、不等对账节流。token 仍走 SSE，这条只推用户问题。
        if (eventType == SyncPayloadCodec.EVENT_USER && enabled()) {
            client?.pushUrgentUser(
                conversationId = conversationId,
                messageId = messageId,
                nodeId = nodeId,
                createdAt = createdAt,
                text = text,
                assistantId = assistantId,
            )
        }
    }

    /** 旧状态事件保留兼容；完成时触发一次对账把最终原文并入对话 */
    fun onStatus(
        conversationId: String,
        status: String,
    ) {
        val reconcile: () -> Unit = {
            if (status.startsWith("finished")) {
                client?.reconcileNow()
            } else {
                client?.scheduleReconcile()
            }
        }
        enqueue(MirrorEvent(conversationId, KIND_STATUS, status, afterAppend = reconcile))
    }

    /** 文件元数据镜像（走沙箱闸门） */
    fun onFileMeta(
        conversationId: String,
        path: String,
        meta: String,
    ) {
        enqueue(MirrorEvent(conversationId, KIND_FILE_META, meta, path))
    }

    companion object {
        const val KIND_MESSAGE_DELTA = "message_delta"
        const val KIND_REALTIME_EVENT = "realtime_event"
        const val KIND_STATUS = "status"
        const val KIND_FILE_META = "file_meta"
        /** 删除只标记，不自动删对端数据；对端收到后提示用户确认 */
        const val KIND_DELETE_MARK = "delete_mark"
    }
}
