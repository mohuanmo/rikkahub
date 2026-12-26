package me.rerere.rikkahub.data.sync.p2p

import android.content.Context
import android.graphics.Bitmap
import android.graphics.BitmapFactory
import android.net.Uri
import android.util.Base64
import me.rerere.rikkahub.data.sync.p2p.ToolImageSync.ImageUrlResolver

/**
 * Android 侧图片可移植化解析器：把工具 / MCP 输出里的本地 file:// / content://
 * 图片读成 data: URI，使对端设备能直接显示。压缩参数与用户图片实时同步保持一致
 * （最长边 1280、质量 80、GIF 保留原始字节），避免 Base64 正文膨胀过大。
 */
class SyncImageResolver(private val context: Context) : ImageUrlResolver {
    override fun resolve(url: String): String? = runCatching {
        if (!url.startsWith("content") && !url.startsWith("file")) return null
        val uri = Uri.parse(url)
        val mime = context.contentResolver.getType(uri) ?: "image/jpeg"
        if (mime == "image/gif") {
            val bytes = context.contentResolver.openInputStream(uri)?.use { it.readBytes() }
                ?: return null
            return "data:image/gif;base64," + Base64.encodeToString(bytes, Base64.NO_WRAP)
        }
        val bounds = BitmapFactory.Options().apply { inJustDecodeBounds = true }
        context.contentResolver.openInputStream(uri)?.use { BitmapFactory.decodeStream(it, null, bounds) }
        val w = bounds.outWidth
        val h = bounds.outHeight
        if (w <= 0 || h <= 0) return null
        var sample = 1
        while (maxOf(w, h) / sample > MAX_EDGE) sample *= 2
        val opts = BitmapFactory.Options().apply { inSampleSize = sample }
        val bitmap = context.contentResolver.openInputStream(uri)?.use {
            BitmapFactory.decodeStream(it, null, opts)
        } ?: return null
        val out = java.io.ByteArrayOutputStream()
        bitmap.compress(Bitmap.CompressFormat.JPEG, QUALITY, out)
        bitmap.recycle()
        "data:image/jpeg;base64," + Base64.encodeToString(out.toByteArray(), Base64.NO_WRAP)
    }.getOrNull()

    companion object {
        private const val MAX_EDGE = 1280
        private const val QUALITY = 80
    }
}
