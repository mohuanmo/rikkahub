package me.rerere.rikkahub.service

import kotlinx.datetime.LocalDateTime
import me.rerere.ai.core.MessageRole
import me.rerere.ai.ui.StreamChunk
import me.rerere.ai.ui.UIMessage
import me.rerere.ai.ui.UIMessagePart
import me.rerere.ai.util.encodeBase64
import me.rerere.rikkahub.data.sync.p2p.ConversationMergeEngine
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * 用户照片同步 + 模型名同步的 wire 往返单测。
 * 覆盖：UIMG 图片编码/解码（含纯图无文字、多图、文本含换行）、
 * modelId\nchunk 格式、图片指纹归一化收敛、FileEncoder 对 data URI 的可识别性。
 */
class SyncPhotoTest {

    // ---------- 用户图片 wire ----------

    @Test
    fun `纯文字消息 wire 不退化（无图片前缀）`() {
        val wire = encodeUserWire("今天天气怎么样", emptyList())
        assertEquals("今天天气怎么样", wire)
        val decoded = decodeUserWire(wire)
        assertEquals("今天天气怎么样", decoded.text)
        assertTrue(decoded.imageDataUris.isEmpty())
    }

    @Test
    fun `文字加图片往返：正文与图片都完整还原`() {
        val img1 = "data:image/jpeg;base64,AAAA"
        val img2 = "data:image/png;base64,BBBB"
        val wire = encodeUserWire("这两张图看看", listOf(img1, img2))
        val decoded = decodeUserWire(wire)
        assertEquals("这两张图看看", decoded.text)
        assertEquals(listOf(img1, img2), decoded.imageDataUris)
    }

    @Test
    fun `纯图片消息（正文空）往返：图片保留、正文为空`() {
        val img = "data:image/jpeg;base64,CCCC"
        val wire = encodeUserWire("", listOf(img))
        val decoded = decodeUserWire(wire)
        assertEquals("", decoded.text)
        assertEquals(listOf(img), decoded.imageDataUris)
    }

    @Test
    fun `正文含换行不破坏图片解析`() {
        val img = "data:image/jpeg;base64,DDDD"
        val text = "第一行\n第二行"
        val wire = encodeUserWire(text, listOf(img))
        val decoded = decodeUserWire(wire)
        assertEquals(text, decoded.text)
        assertEquals(listOf(img), decoded.imageDataUris)
    }

    @Test
    fun `非 data 图片被过滤，不会作为图片 part 传给模型`() {
        // 模拟异常的 content:// 混入（正常 A 端已转换，这里验证 B 端防御）
        val text = "看这个"
        val wire = "UIMG:content://media/123\n$text"
        val decoded = decodeUserWire(wire)
        assertEquals(text, decoded.text)
        assertTrue("本地 uri 不应作为可同步图片", decoded.imageDataUris.isEmpty())
    }

    // ---------- modelId + chunk wire ----------

    @Test
    fun `chunk 携带 modelId 往返：B 端能拿到模型名`() {
        val modelId = "a1b2c3d4-0000-0000-0000-000000000001"
        val chunk = StreamChunk.TextDelta("t1", "你好")
        val wire = chunk.encodeForSync(modelId)
        val decoded = decodeSyncChunk(wire)
        assertTrue("解码不应失败", decoded != null)
        assertEquals(modelId, decoded!!.modelId)
        assertEquals(chunk, decoded.chunk)
    }

    @Test
    fun `空 modelId 往返：解码得到 null，不误吞 chunk`() {
        val chunk = StreamChunk.Finish()
        val wire = chunk.encodeForSync("")
        val decoded = decodeSyncChunk(wire)
        assertTrue(decoded != null)
        assertEquals(null, decoded!!.modelId?.takeIf { it.isNotBlank() })
        assertEquals(chunk, decoded.chunk)
    }

    // ---------- 图片指纹归一化收敛 ----------

    private fun messageWithImage(parts: List<UIMessagePart>, modelId: String? = null): UIMessage =
        UIMessage(
            id = kotlin.uuid.Uuid.parse("00000000-0000-0000-0000-000000000001"),
            role = MessageRole.USER,
            parts = parts,
            createdAt = LocalDateTime.parse("2026-11-29T14:00:00"),
            modelId = modelId?.let { kotlin.uuid.Uuid.parse(it) },
        )

    @Test
    fun `同一条带图消息 A本地uri 与 B data uri 指纹相等（收敛）`() {
        val a = messageWithImage(
            listOf(
                UIMessagePart.Text("看这张"),
                UIMessagePart.Image("content://media/external/images/1"),
            )
        )
        val b = messageWithImage(
            listOf(
                UIMessagePart.Text("看这张"),
                UIMessagePart.Image("data:image/jpeg;base64,AAAA"),
            )
        )
        assertEquals(
            "A 本地 content:// 与 B 同步后的 data URI 必须同指纹，否则待处理差异永不消失",
            ConversationMergeEngine.fingerprint(a),
            ConversationMergeEngine.fingerprint(b),
        )
    }

    @Test
    fun `图片数量不同指纹不同（真实差异不被吞掉）`() {
        val one = messageWithImage(listOf(UIMessagePart.Image("data:image/jpeg;base64,AAAA")))
        val two = messageWithImage(
            listOf(
                UIMessagePart.Image("data:image/jpeg;base64,AAAA"),
                UIMessagePart.Image("data:image/jpeg;base64,BBBB"),
            )
        )
        assertNotEquals(ConversationMergeEngine.fingerprint(one), ConversationMergeEngine.fingerprint(two))
    }

    @Test
    fun `正文不同指纹不同`() {
        val a = messageWithImage(
            listOf(UIMessagePart.Text("你好"), UIMessagePart.Image("data:image/jpeg;base64,AAAA"))
        )
        val b = messageWithImage(
            listOf(UIMessagePart.Text("再见"), UIMessagePart.Image("data:image/jpeg;base64,AAAA"))
        )
        assertNotEquals(ConversationMergeEngine.fingerprint(a), ConversationMergeEngine.fingerprint(b))
    }

    @Test
    fun `modelId 不同指纹不同（缺模型名能被对账纠正）`() {
        val id1 = "00000000-0000-0000-0000-000000000001"
        val id2 = "00000000-0000-0000-0000-000000000002"
        val a = messageWithImage(listOf(UIMessagePart.Text("hi")), modelId = id1)
        val b = messageWithImage(listOf(UIMessagePart.Text("hi")), modelId = id2)
        assertNotEquals(ConversationMergeEngine.fingerprint(a), ConversationMergeEngine.fingerprint(b))
    }

    // ---------- B 端图片能被模型请求链路识别 ----------

    @Test
    fun `B端还原的data图片能被encodeBase64识别（追问时模型能看到图）`() {
        val decoded = decodeUserWire(encodeUserWire("这两张图", listOf(
            "data:image/jpeg;base64,AAAA",
            "data:image/png;base64,BBBB",
        )))
        decoded.imageDataUris.forEach { uri ->
            val part = UIMessagePart.Image(uri)
            val encoded = part.encodeBase64()
            assertTrue("data URI 必须能被 encodeBase64 识别: $uri", encoded.isSuccess)
            // base64 原样回传，mime 从 data: 头解析，模型链路可直接消费
            assertEquals(uri, encoded.getOrThrow().base64)
            assertTrue(encoded.getOrThrow().mimeType.startsWith("image/"))
        }
    }
}
