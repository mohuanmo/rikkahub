package me.rerere.rikkahub.data.sync.p2p

import android.content.Context
import java.io.File

/**
 * 沙箱（workspace）优先安装到外部目录。
 *
 * 路径规范沿用 WorkspaceStorageMount：/sdcard 别名归一到 shared root，
 * 只接受 /storage/... 形式，非法路径拒绝。外部目录不可用时回退到内部 filesDir。
 */
object ExternalWorkspaceRoot {
    const val WORKSPACES_DIR = "workspaces"

    /** 解析 workspace 根目录：优先外部目录，否则内部 filesDir/workspaces */
    fun resolve(context: Context, preferExternal: Boolean, externalPath: String): File {
        if (preferExternal && externalPath.isNotBlank()) {
            val (ok, normalized) = normalize(externalPath)
            if (ok) {
                val dir = File(normalized, WORKSPACES_DIR)
                if (dir.parentFile?.canWrite() == true || safeMkdirs(dir)) return dir
            }
        }
        return File(context.filesDir, WORKSPACES_DIR)
    }

    /** 路径规范化：返回 (是否合法, 归一化路径) */
    fun normalize(path: String): Pair<Boolean, String> {
        val trimmed = path.trim()
        val resolved = when {
            trimmed.startsWith("/sdcard/") -> "/storage/emulated/0/" + trimmed.removePrefix("/sdcard/")
            trimmed == "/sdcard" -> "/storage/emulated/0"
            trimmed.startsWith("/storage/") -> trimmed
            else -> return false to ""
        }
        // 拒绝路径穿越
        if (resolved.contains("..")) return false to ""
        return true to resolved
    }

    private fun safeMkdirs(dir: File): Boolean = runCatching { dir.mkdirs() || dir.exists() }.getOrDefault(false)
}
