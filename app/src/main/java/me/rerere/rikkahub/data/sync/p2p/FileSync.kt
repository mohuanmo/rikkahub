package me.rerere.rikkahub.data.sync.p2p

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.io.File
import java.security.MessageDigest

/**
 * 文件同步：内容寻址（SHA-256）+ 分块 + 增量去重。
 *
 * 元数据走同步日志（SyncEvent），文件本体按内容哈希分块传输：
 * 接收方先报已有块哈希，发送方只传缺失块，实现断点续传与去重。
 * 沙箱路径必须过 SandboxGuard 闸门。
 */
object FileSync {
    const val DEFAULT_CHUNK_SIZE = 256 * 1024

    data class ChunkMeta(val hash: String, val size: Int)

    data class FileManifest(
        val path: String,
        val totalSize: Long,
        val chunks: List<ChunkMeta>,
    ) {
        val contentHash: String get() = FileSync.sha256(chunks.joinToString("") { it.hash }.toByteArray()).take(32)
    }

    suspend fun manifestOf(file: File, chunkSize: Int = DEFAULT_CHUNK_SIZE): FileManifest =
        withContext(Dispatchers.IO) {
            val chunks = mutableListOf<ChunkMeta>()
            val buffer = ByteArray(chunkSize)
            file.inputStream().use { input ->
                while (true) {
                    val read = input.read(buffer)
                    if (read <= 0) break
                    chunks += ChunkMeta(
                        hash = FileSync.sha256(buffer.copyOf(read)),
                        size = read,
                    )
                }
            }
            FileManifest(
                path = file.path,
                totalSize = file.length(),
                chunks = chunks,
            )
        }

    /** 计算接收方缺失的块下标（按哈希比对，增量只传这些） */
    fun missingChunkIndexes(local: FileManifest, remote: FileManifest): List<Int> {
        val localHashes = local.chunks.map { it.hash }.toSet()
        return remote.chunks.mapIndexedNotNull { index, chunk ->
            index.takeIf { chunk.hash !in localHashes }
        }
    }

    suspend fun readChunk(file: File, index: Int, chunkSize: Int = DEFAULT_CHUNK_SIZE): ByteArray =
        withContext(Dispatchers.IO) {
            val offset = index.toLong() * chunkSize
            file.inputStream().use { input ->
                input.skip(offset)
                val buffer = ByteArray(chunkSize)
                val read = input.read(buffer)
                if (read <= 0) ByteArray(0) else buffer.copyOf(read)
            }
        }

    fun sha256(bytes: ByteArray): String {
        val digest = MessageDigest.getInstance("SHA-256").digest(bytes)
        return digest.joinToString("") { "%02x".format(it) }
    }
}
