package me.rerere.rikkahub.data.sync.p2p

import kotlinx.datetime.LocalDateTime
import me.rerere.ai.core.MessageRole
import me.rerere.ai.ui.StreamChunk
import me.rerere.ai.ui.StreamChunkHandler
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessagePart
import me.rerere.rikkahub.utils.JsonInstant
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * 验证「A 端原始 StreamChunk → 序列化推送 → B 端反序列化 → 复用同一个 StreamChunkHandler」链路：
 * B 端得到与 A 端逐字段一致的消息结构，尤其是「消息→工具调用→消息」的顺序必须原样保留，
 * 工具是原生的 [UIMessagePart.Tool]，不是任何人类可读伪文本。
 */
class SyncChunkReplayTest {
    private fun encode(chunk: StreamChunk): String =
        JsonInstant.encodeToString(StreamChunk.serializer(), chunk)

    private fun decode(text: String): StreamChunk =
        JsonInstant.decodeFromString<StreamChunk>(text)

    /** 一条典型的「先说话 → 调工具 → 再说话」的 chunk 序列。 */
    private fun turnChunks(): List<StreamChunk> = listOf(
        StreamChunk.TextStart("t1"),
        StreamChunk.TextDelta("t1", "我先查一下。"),
        StreamChunk.TextEnd("t1"),
        StreamChunk.ToolCallStart("call-1", "web_search"),
        StreamChunk.ToolCallDelta("call-1", toolNameDelta = "", inputDelta = "{\"q\":")
        ,
        StreamChunk.ToolCallDelta("call-1", toolNameDelta = "", inputDelta = "\"天气\"}"),
        StreamChunk.ToolCallEnd("call-1"),
        StreamChunk.ToolCallOutput("call-1", "今天晴，26°C"),
        StreamChunk.TextStart("t2"),
        StreamChunk.TextDelta("t2", "查到了：今天晴。"),
        StreamChunk.TextEnd("t2"),
        StreamChunk.Finish(),
    )

    private fun emptyAssistant(): UIMessage = UIMessage(
        role = MessageRole.ASSISTANT,
        parts = emptyList(),
        createdAt = LocalDateTime.parse("2026-11-29T14:00:00"),
    )

    @Test
    fun `A and B produce byte-identical message structure through chunk replay`() {
        val chunks = turnChunks()

        // A 端：AgentLoop 用一台 handler 顺序喂全部 chunk
        val handlerA = StreamChunkHandler(null)
        var msgA = emptyAssistant()
        chunks.forEach { msgA = handlerA.handle(listOf(msgA), it).single() }

        // B 端：每条 chunk 序列化→反序列化后，用同一类 handler 顺序喂入
        val handlerB = StreamChunkHandler(null)
        var msgB = emptyAssistant()
        val wire = chunks.map { encode(it) }        // A 端发出的 wire 文本
        wire.forEach { msgB = handlerB.handle(listOf(msgB), decode(it)).single() }

        assertEquals("B 端 part 数量应与 A 端一致", msgA.parts.size, msgB.parts.size)
        msgA.parts.forEachIndexed { i, a ->
            assertEquals("第 $i 个 part 类型应一致", a::class, msgB.parts[i]::class)
            assertEquals("第 $i 个 part 内容应一致", a, msgB.parts[i])
        }
    }

    @Test
    fun `part order is message then tool then message`() {
        val chunks = turnChunks()
        val handler = StreamChunkHandler(null)
        var msg = emptyAssistant()
        chunks.forEach { msg = handler.handle(listOf(msg), it).single() }

        val kinds = msg.parts.map { it::class.simpleName }
        // TextStart/TextDelta/TextEnd(t1) -> Text；ToolCall* -> Tool；TextStart/TextDelta(t2) -> Text
        assertEquals(listOf("Text", "Tool", "Text"), kinds)

        val tool = msg.parts[1] as UIMessagePart.Tool
        assertEquals("web_search", tool.toolName)
        assertEquals("{\"q\":\"天气\"}", tool.input)
        assertTrue("工具输出应保留", tool.output.isNotEmpty())
        assertEquals("我先查一下。", (msg.parts[0] as UIMessagePart.Text).text)
        assertEquals("查到了：今天晴。", (msg.parts[2] as UIMessagePart.Text).text)
    }

    @Test
    fun `reasoning and answer both survive round trip as native parts`() {
        val chunks = listOf(
            StreamChunk.ReasoningStart("r1"),
            StreamChunk.ReasoningDelta("r1", "让我想想"),
            StreamChunk.ReasoningEnd("r1"),
            StreamChunk.TextStart("t1"),
            StreamChunk.TextDelta("t1", "答案是 42"),
            StreamChunk.TextEnd("t1"),
            StreamChunk.Finish(),
        )
        val handlerA = StreamChunkHandler(null)
        var a = emptyAssistant()
        chunks.forEach { a = handlerA.handle(listOf(a), it).single() }

        val handlerB = StreamChunkHandler(null)
        var b = emptyAssistant()
        chunks.map { encode(it) }.forEach { b = handlerB.handle(listOf(b), decode(it)).single() }

        assertEquals(listOf("Reasoning", "Text"), b.parts.map { it::class.simpleName })
        assertEquals(listOf("Reasoning", "Text"), a.parts.map { it::class.simpleName })
        // Reasoning 的 createdAt/finishedAt 由两端 handler 各自用本地时钟生成，天然不同；
        // 同步只关心正文与类型一致，时间戳以 B 端本地为准（显示更合理）。
        assertEquals(
            (a.parts[0] as UIMessagePart.Reasoning).reasoning,
            (b.parts[0] as UIMessagePart.Reasoning).reasoning,
        )
        assertEquals(
            (a.parts[1] as UIMessagePart.Text).text,
            (b.parts[1] as UIMessagePart.Text).text,
        )
        assertEquals("让我想想", (b.parts[0] as UIMessagePart.Reasoning).reasoning)
        assertEquals("答案是 42", (b.parts[1] as UIMessagePart.Text).text)
    }

    @Test
    fun `server tool chunk round trips with status and json payload`() {
        val chunks = listOf(
            StreamChunk.ServerToolStart("st-1", "web_search"),
            StreamChunk.ServerToolInputDelta("st-1", "{\"q\": \"RikkaHub\"}"),
            StreamChunk.ServerToolInputEnd("st-1"),
            StreamChunk.ServerToolEnd(
                "st-1",
                input = null,
                output = kotlinx.serialization.json.JsonPrimitive("done"),
                status = me.rerere.ai.ui.ServerToolStatus.COMPLETED,
            ),
            StreamChunk.Finish(),
        )
        val handlerA = StreamChunkHandler(null)
        var a = emptyAssistant()
        chunks.forEach { a = handlerA.handle(listOf(a), it).single() }

        val handlerB = StreamChunkHandler(null)
        var b = emptyAssistant()
        chunks.map { encode(it) }.forEach { b = handlerB.handle(listOf(b), decode(it)).single() }

        assertEquals(a.parts, b.parts)
        val st = b.parts.filterIsInstance<UIMessagePart.ServerTool>().firstOrNull()
        assertTrue("服务端工具 part 应存在", st != null)
        assertEquals("web_search", st!!.toolName)
        assertEquals(me.rerere.ai.ui.ServerToolStatus.COMPLETED, st.status)
    }

    @Test
    fun `every stream chunk subclass serializes and deserializes`() {
        val all = listOf(
            StreamChunk.TextStart("x"), StreamChunk.TextDelta("x", "a"), StreamChunk.TextEnd("x"),
            StreamChunk.ReasoningStart("x"), StreamChunk.ReasoningDelta("x", "b"), StreamChunk.ReasoningEnd("x"),
            StreamChunk.ToolCallStart("x", "t"), StreamChunk.ToolCallDelta("x"), StreamChunk.ToolCallEnd("x"),
            StreamChunk.ToolCallOutput("x", "o"),
            StreamChunk.ServerToolStart("x", "t"), StreamChunk.ServerToolInputDelta("x", "i"),
            StreamChunk.ServerToolInputEnd("x"),
            StreamChunk.ServerToolEnd("x", status = me.rerere.ai.ui.ServerToolStatus.COMPLETED),
            StreamChunk.ImageStart("x"), StreamChunk.ImageDelta("x", "AAAA"), StreamChunk.ImageSnapshot("x", "BBBB"),
            StreamChunk.ImageEnd("x"),
            StreamChunk.Annotations(emptyList()),
            StreamChunk.Finish(),
        )
        all.forEach { chunk ->
            val round = decode(encode(chunk))
            assertEquals("chunk ${chunk::class.simpleName} round-trip 应相等", chunk, round)
        }
    }
}
