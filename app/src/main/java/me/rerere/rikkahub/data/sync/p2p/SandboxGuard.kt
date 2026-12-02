package me.rerere.rikkahub.data.sync.p2p

import me.rerere.rikkahub.data.files.FileFolders

/**
 * 沙箱同步闸门：沙箱内文件严禁同步，除非用户手动开启且已二次确认。
 *
 * 沙箱路径来自 RepositoryModule 中 WorkspaceManager 的 baseDir 与 bind mounts：
 *  - workspaces      （proot rootfs，baseDir = filesDir/workspaces）
 *  - builtin_skills  （bind mount -> /builtin_skills）
 *  - tool_outputs    （bind mount -> /tool_outputs）
 *
 * 默认可同步目录与现有备份链一致：upload / skills / fonts / media_creation。
 */
object SandboxGuard {
    /** 默认禁止同步的沙箱根路径 */
    val SANDBOX_ROOTS: Set<String> = setOf(
        "workspaces",
        FileFolders.BUILTIN_SKILLS,
        FileFolders.TOOL_OUTPUTS,
    )

    /** 默认可同步路径 */
    val DEFAULT_SYNCABLE: Set<String> = setOf(
        FileFolders.UPLOAD,
        FileFolders.SKILLS,
        FileFolders.FONTS,
        FileFolders.MEDIA_CREATION,
    )

    enum class Decision {
        ALLOWED_DEFAULT,
        ALLOWED_BY_CONFIRM,
        BLOCKED_SANDBOX,
        NEED_CONFIRM,
        BLOCKED_UNKNOWN,
    }

    /**
     * 判断一个路径能否同步。
     * [sandboxEnabled] 与 [sandboxConfirmed] 来自设置的 syncConfig。
     */
    fun decide(path: String, sandboxEnabled: Boolean, sandboxConfirmed: Boolean): Decision {
        val root = path.trim().trimStart('/').split('/').firstOrNull().orEmpty()
        if (root in SANDBOX_ROOTS) {
            if (!sandboxEnabled) return Decision.BLOCKED_SANDBOX
            if (!sandboxConfirmed) return Decision.NEED_CONFIRM
            return Decision.ALLOWED_BY_CONFIRM
        }
        if (root in DEFAULT_SYNCABLE) return Decision.ALLOWED_DEFAULT
        return Decision.BLOCKED_UNKNOWN
    }

    fun canSync(path: String, sandboxEnabled: Boolean, sandboxConfirmed: Boolean): Boolean {
        return when (decide(path, sandboxEnabled, sandboxConfirmed)) {
            Decision.ALLOWED_DEFAULT, Decision.ALLOWED_BY_CONFIRM -> true
            else -> false
        }
    }

    /** 是否为沙箱路径（用于给 SyncEvent 打 sandbox 标记） */
    fun isSandbox(path: String): Boolean {
        val root = path.trim().trimStart('/').split('/').firstOrNull().orEmpty()
        return root in SANDBOX_ROOTS
    }
}
