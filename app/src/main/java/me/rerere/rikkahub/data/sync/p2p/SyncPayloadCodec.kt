package me.rerere.rikkahub.data.sync.p2p

/**
 * 同步事件 payload 的纯编解码。
 *
 * 只做一次分隔定位，正文/标题保留为原 payload 的一段视图语义（当前实现为一次 substring），
 * 不在解析层引入额外缓冲或多次复制。解析失败返回 null，由调用方跳过该事件。
 */
object SyncPayloadCodec {
    /** 实时事件类型：thinking/answer 是 token 增量，其余是独立控制事件，不能拆 token。 */
    const val EVENT_USER = "user"
    /**
     * 用户消息图片：独立于 [EVENT_USER] 正文单独发送。
     * 正文事件只带文字、体积恒定，保证任何图片失败都不影响文字上屏；
     * 本事件带 (正文+图片) wire，按 messageId 幂等补到同一条 USER 消息上。
     */
    const val EVENT_USER_IMAGE = "user_image"
    const val EVENT_THINKING = "thinking"
    const val EVENT_ANSWER = "answer"
    const val EVENT_DONE = "done"
    const val EVENT_ERROR = "error"
    const val EVENT_TOOL = "tool"
    const val EVENT_STATUS = "status"
    /** 标题生成后即时同步：text 带 (ts,device) 版本戳，B 端按 LWW 更新会话标题 */
    const val EVENT_TITLE = "title"
    /** 分支选择变化（新分支/手动切换）：text 带 (ts,device,nodeId,selectIndex) */
    const val EVENT_BRANCH = "branch"
    /**
     * 原始 StreamChunk 增量：text 是完整 StreamChunk 的 JSON 序列化。
     * B 端复用 A 端同一个 StreamChunkHandler 按序喂入，得到与 A 端逐字节一致的消息结构
     * （文本/思考/工具/服务端工具全部原生 part），无需伪文本重建，全程无感。
     */
    const val EVENT_CHUNK = "chunk"

    private const val REALTIME_TAG = "V3"
    private const val REALTIME_SEP = '\u001f'
    private const val REALTIME_FIELD_COUNT = 11
    private const val STAMP_SEP = '\u001f'

    data class RealtimeEvent(
        val sessionId: String,
        val assistantId: String,
        val conversationId: String,
        val messageId: String,
        val nodeId: String,
        val createdAt: String,
        val streamId: String,
        val seq: Long,
        val eventType: String,
        val text: String,
    )

    data class StampedText(val ts: Long, val device: String, val text: String)

    data class BranchSelection(
        val nodeId: String,
        val selectIndex: Int,
        val ts: Long,
        val device: String,
    )

    /** 给控制事件正文加 LWW 版本戳；正文里允许出现任意字符（包括 | 和换行）。 */
    fun encodeStampText(ts: Long, device: String, text: String): String =
        listOf(ts.toString(), device, text).joinToString(STAMP_SEP.toString())

    fun decodeStampText(raw: String): StampedText? {
        val parts = raw.split(STAMP_SEP, limit = 3)
        if (parts.size != 3) return null
        val ts = parts[0].toLongOrNull() ?: return null
        return StampedText(ts, parts[1], parts[2])
    }

    fun encodeBranchText(nodeId: String, selectIndex: Int, ts: Long, device: String): String =
        encodeStampText(ts, device, "$nodeId$STAMP_SEP$selectIndex")

    fun decodeBranchText(raw: String): BranchSelection? {
        val stamped = decodeStampText(raw) ?: return null
        val parts = stamped.text.split(STAMP_SEP, limit = 2)
        if (parts.size != 2) return null
        val index = parts[1].toIntOrNull() ?: return null
        return BranchSelection(parts[0], index, stamped.ts, stamped.device)
    }

    data class MessageDelta(
        val messageId: String,
        val text: String,
        /** v2 才有：对端还没有这条消息时用它创建临时助手消息 */
        val nodeId: String? = null,
        val createdAt: String? = null,
    )

    data class DeleteMark(
        val deletedAt: Long,
        val title: String,
    )

    /**
     * v2 负载带 nodeId 与消息创建时间，让对端在「同一对话但还没有这条新消息」
     * 时也能先建临时助手消息显示流式文本；生成结束后原文合并会覆盖它。
     */
    fun encodeMessageDeltaV2(
        messageId: String,
        nodeId: String,
        createdAt: String,
        text: String,
    ): String = listOf("V2", messageId, nodeId, createdAt, text).joinToString("|")

    /** 兼容旧包：旧格式只有 messageId 与文本。 */
    fun encodeMessageDelta(messageId: String, text: String): String = "$messageId\n$text"

    fun decodeMessageDelta(payload: String): MessageDelta? {
        if (payload.startsWith("V2|")) {
            val parts = payload.split("|", limit = 5)
            if (parts.size != 5 || parts[1].isEmpty() || parts[2].isEmpty()) return null
            return MessageDelta(
                messageId = parts[1],
                nodeId = parts[2],
                createdAt = parts[3],
                text = parts[4],
            )
        }
        val sep = payload.indexOf('\n')
        if (sep <= 0) return null
        val messageId = payload.substring(0, sep)
        if (messageId.isEmpty()) return null
        return MessageDelta(messageId, payload.substring(sep + 1))
    }

    /**
     * token/chunk 增量和控制事件的统一 wire 格式。
     *
     * 正文固定放最后一个字段并限制 split 次数，正文里的换行/竖线/分隔符都不会破坏结构；
     * 解析时只在固定元数据区做一次 split，不引入 JSON 等额外对象副本。
     */
    fun encodeRealtimeEvent(event: RealtimeEvent): String = buildString {
        append(REALTIME_TAG)
        append(REALTIME_SEP).append(event.sessionId)
        append(REALTIME_SEP).append(event.assistantId)
        append(REALTIME_SEP).append(event.conversationId)
        append(REALTIME_SEP).append(event.messageId)
        append(REALTIME_SEP).append(event.nodeId)
        append(REALTIME_SEP).append(event.createdAt)
        append(REALTIME_SEP).append(event.streamId)
        append(REALTIME_SEP).append(event.seq)
        append(REALTIME_SEP).append(event.eventType)
        append(REALTIME_SEP).append(event.text)
    }

    fun decodeRealtimeEvent(payload: String): RealtimeEvent? {
        if (!payload.startsWith("$REALTIME_TAG$REALTIME_SEP")) return null
        val parts = payload.split(REALTIME_SEP, limit = REALTIME_FIELD_COUNT)
        if (parts.size != REALTIME_FIELD_COUNT) return null
        val seq = parts[8].toLongOrNull() ?: return null
        if (parts[1].isEmpty() || parts[3].isEmpty() || parts[9].isEmpty()) return null
        return RealtimeEvent(
            sessionId = parts[1],
            assistantId = parts[2],
            conversationId = parts[3],
            messageId = parts[4],
            nodeId = parts[5],
            createdAt = parts[6],
            streamId = parts[7],
            seq = seq,
            eventType = parts[9],
            text = parts[10],
        )
    }

    fun encodeDeleteMark(deletedAt: Long, title: String): String {
        val safeTitle = title.replace('\n', ' ').replace('\r', ' ')
        return "$deletedAt\n$safeTitle"
    }

    fun decodeDeleteMark(payload: String): DeleteMark? {
        val sep = payload.indexOf('\n')
        if (sep <= 0) return null
        val deletedAt = payload.substring(0, sep).toLongOrNull() ?: return null
        return DeleteMark(deletedAt, payload.substring(sep + 1))
    }
}
