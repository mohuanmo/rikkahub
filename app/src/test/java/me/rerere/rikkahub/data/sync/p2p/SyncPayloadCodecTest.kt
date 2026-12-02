package me.rerere.rikkahub.data.sync.p2p

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class SyncPayloadCodecTest {
    @Test
    fun `message delta keeps multiline snapshot intact`() {
        val id = "00000000-0000-0000-0000-0000000000aa"
        val text = "第一行\n第二行\n第三行\n"
        val payload = SyncPayloadCodec.encodeMessageDelta(id, text)

        val decoded = SyncPayloadCodec.decodeMessageDelta(payload)!!
        assertEquals(id, decoded.messageId)
        assertEquals(text, decoded.text)
    }

    @Test
    fun `message delta allows empty snapshot but rejects missing id`() {
        val empty = SyncPayloadCodec.decodeMessageDelta("id-1\n")!!
        assertEquals("id-1", empty.messageId)
        assertEquals("", empty.text)

        assertNull(SyncPayloadCodec.decodeMessageDelta(""))
        assertNull(SyncPayloadCodec.decodeMessageDelta("no-separator"))
        assertNull(SyncPayloadCodec.decodeMessageDelta("\ntext"))
    }

    @Test
    fun `message delta v2 carries node id and created time`() {
        val text = "流式|内容\n第二行"
        val payload = SyncPayloadCodec.encodeMessageDeltaV2(
            messageId = "msg-1",
            nodeId = "node-1",
            createdAt = "2026-11-29T14:00:00",
            text = text,
        )
        val decoded = SyncPayloadCodec.decodeMessageDelta(payload)!!
        assertEquals("msg-1", decoded.messageId)
        assertEquals("node-1", decoded.nodeId)
        assertEquals("2026-11-29T14:00:00", decoded.createdAt)
        assertEquals(text, decoded.text)
    }

    @Test
    fun `realtime event carries all required stream identifiers and raw delta`() {
        val rawDelta = "前缀|含分隔符\u001f与换行\n以及竖线|"
        val payload = SyncPayloadCodec.encodeRealtimeEvent(
            SyncPayloadCodec.RealtimeEvent(
                sessionId = "session-1",
                assistantId = "assistant-1",
                conversationId = "conv-1",
                messageId = "msg-1",
                nodeId = "node-1",
                createdAt = "2026-11-29T14:00:00",
                streamId = "stream-1",
                seq = 42L,
                eventType = SyncPayloadCodec.EVENT_THINKING,
                text = rawDelta,
            )
        )

        val decoded = SyncPayloadCodec.decodeRealtimeEvent(payload)!!
        assertEquals("session-1", decoded.sessionId)
        assertEquals("assistant-1", decoded.assistantId)
        assertEquals("conv-1", decoded.conversationId)
        assertEquals("msg-1", decoded.messageId)
        assertEquals("node-1", decoded.nodeId)
        assertEquals("2026-11-29T14:00:00", decoded.createdAt)
        assertEquals("stream-1", decoded.streamId)
        assertEquals(42L, decoded.seq)
        assertEquals(SyncPayloadCodec.EVENT_THINKING, decoded.eventType)
        assertEquals(rawDelta, decoded.text)
    }

    @Test
    fun `delete mark sanitizes title and round trips`() {
        val payload = SyncPayloadCodec.encodeDeleteMark(1_700_000_000_123L, "标题\n带换行\r回车")

        // payload 结构相同是正常的；消费端按 kind 区分，不会把 delete_mark 当流式增量处理
        val decodedAsDelta = SyncPayloadCodec.decodeMessageDelta(payload)
        assertEquals("1700000000123", decodedAsDelta?.messageId)

        val mark = SyncPayloadCodec.decodeDeleteMark(payload)!!
        assertEquals(1_700_000_000_123L, mark.deletedAt)
        assertEquals("标题 带换行 回车", mark.title)
    }

    @Test
    fun `delete mark rejects malformed payload`() {
        assertNull(SyncPayloadCodec.decodeDeleteMark(""))
        assertNull(SyncPayloadCodec.decodeDeleteMark("not-a-timestamp\ntitle"))
        assertNull(SyncPayloadCodec.decodeDeleteMark("123"))
    }
}
