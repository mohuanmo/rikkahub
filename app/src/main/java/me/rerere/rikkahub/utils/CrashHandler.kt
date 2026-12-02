package me.rerere.rikkahub.utils

import android.app.Application
import android.content.Context
import android.content.Intent
import android.os.Build
import android.os.Process
import android.util.Log
import androidx.core.content.edit

private const val TAG = "CrashHandler"
private const val PREFS_NAME = "crash_handler"
private const val KEY_CRASHED = "crashed"
private const val KEY_STACKTRACE = "stacktrace"
private const val MAX_STACKTRACE_LENGTH = 8000

/** 崩溃界面跑在独立进程，见 AndroidManifest.xml 中 CrashActivity 的 android:process。 */
private const val CRASH_PROCESS_SUFFIX = ":crash"

object CrashHandler {
    /**
     * 崩溃信息格式化为纯函数，便于单测。
     * [maxLength] 必须在调用方截断，保证写入 SharedPreferences 是同步的一小块数据。
     */
    fun formatStackTrace(threadName: String, throwable: Throwable, maxLength: Int = MAX_STACKTRACE_LENGTH): String =
        buildString {
            appendLine("Thread: $threadName")
            appendLine(throwable.stackTraceToString())
        }.take(maxLength)

    /**
     * 必须在 Application.attachBaseContext 里最先调用：
     * 这样备份恢复、Koin 初始化、通知渠道之前的崩溃也能捕获。
     */
    fun install(context: Context) {
        val appContext = context.applicationContext
        val defaultHandler = Thread.getDefaultUncaughtExceptionHandler()
        // 防重入：崩溃处理过程中再次崩溃时，绝不再启动崩溃页（那是卡死循环的根因）
        var handling = false
        Thread.setDefaultUncaughtExceptionHandler { thread, throwable ->
            if (handling) {
                Log.e(TAG, "Recursive crash while handling, bail out", throwable)
                if (defaultHandler != null) {
                    defaultHandler.uncaughtException(thread, throwable)
                } else {
                    Process.killProcess(Process.myPid())
                    kotlin.system.exitProcess(10)
                }
                return@setDefaultUncaughtExceptionHandler
            }
            handling = true

            Log.e(TAG, "Uncaught exception on thread ${thread.name}", throwable)

            // 崩溃页进程自己崩了：静默结束，既不弹系统「已停止」，也不重启自己
            if (isCrashProcess(appContext)) {
                Process.killProcess(Process.myPid())
                kotlin.system.exitProcess(10)
                return@setDefaultUncaughtExceptionHandler
            }

            // 同步落盘：崩溃后主线程随时被杀，commit() 保证写完再继续
            runCatching {
                markCrashed(appContext, formatStackTrace(thread.name, throwable))
            }.onFailure { Log.e(TAG, "Failed to persist crash info", it) }

            // 崩溃界面在独立进程 + 独立 task（taskAffinity=":crash"），
            // 绝不复用主进程的 task，避免清掉主 task 后卡在闪屏。
            runCatching {
                val intent = Intent(appContext, me.rerere.rikkahub.ui.activity.CrashActivity::class.java).apply {
                    addFlags(Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_NO_ANIMATION)
                }
                appContext.startActivity(intent)
            }.onFailure { Log.e(TAG, "Failed to start crash activity", it) }

            Process.killProcess(Process.myPid())
            kotlin.system.exitProcess(10)
        }
    }

    /**
     * 当前进程是否为崩溃界面进程。
     * 进程名只能由系统 API 给出，不能用 runningAppProcesses/`/proc/cmdline` 猜——
     * 后者在部分 ROM 上被改写成主进程名，误判会让崩溃页进程重复初始化并死循环。
     */
    fun isCrashProcess(context: Context): Boolean =
        currentProcessName()?.endsWith(CRASH_PROCESS_SUFFIX) == true

    /** API 28+ 用官方 API；26/27 反射 ActivityThread；最后才用 /proc 兜底。 */
    fun currentProcessName(): String? {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
            runCatching { Application.getProcessName() }.getOrNull()
                ?.let { return it }
        }
        runCatching {
            val clazz = Class.forName("android.app.ActivityThread")
            val method = clazz.getDeclaredMethod("currentProcessName")
            method.isAccessible = true
            method.invoke(null) as? String
        }.getOrNull()?.let { if (it.isNotBlank()) return it }
        return runCatching {
            java.io.File("/proc/${Process.myPid()}/cmdline")
                .readBytes().toString(Charsets.UTF_8).trim('\u0000').ifEmpty { null }
        }.getOrNull()
    }

    fun hasCrashed(context: Context): Boolean =
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .getBoolean(KEY_CRASHED, false)

    fun getStackTrace(context: Context): String? =
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .getString(KEY_STACKTRACE, null)

    fun clearCrashed(context: Context) {
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .edit { remove(KEY_CRASHED).remove(KEY_STACKTRACE) }
    }

    private fun markCrashed(context: Context, stackTrace: String) {
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .edit(commit = true) {
                putBoolean(KEY_CRASHED, true)
                putString(KEY_STACKTRACE, stackTrace)
            }
    }
}
