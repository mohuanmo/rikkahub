package me.rerere.rikkahub.data.sync.p2p

import android.util.Log
import io.ktor.server.application.Application
import io.ktor.server.cio.CIO
import io.ktor.server.cio.CIOApplicationEngine
import io.ktor.server.engine.EmbeddedServer
import io.ktor.server.engine.embeddedServer
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import java.net.ServerSocket

private const val TAG = "SyncServer"

/**
 * 独立同步 HTTP 服务：启动时随机占用一个可用端口，再把真实端口交给 mDNS 广播。
 *
 * 关键约束（用户要求）：
 * - 端口不固定：用 ServerSocket(0) 让系统分配空闲端口；
 * - 端口通过发现阶段确立：SyncDiscovery.start(实际端口) 广播给对端，
 *   SyncClient 从 peer.address:peer.port 请求，不依赖任何配置文件中的固定端口。
 *
 * 与 WebServer 完全解耦：WebServer 关闭时同步仍可工作。
 */
class SyncServer {
    private var server: EmbeddedServer<CIOApplicationEngine, CIOApplicationEngine.Configuration>? = null
    private val _boundPort = MutableStateFlow(0)
    val boundPort: StateFlow<Int> = _boundPort

    val isRunning: Boolean get() = server != null

    /** 启动并返回实际绑定的随机端口；已启动则返回现有端口 */
    @Synchronized
    fun start(module: Application.() -> Unit): Int {
        if (server != null) return _boundPort.value
        val port = findAvailablePort()
        server = embeddedServer(CIO, port = port, host = "0.0.0.0", module = module).start(wait = false)
        _boundPort.value = port
        Log.i(TAG, "started on random port $port")
        return port
    }

    @Synchronized
    fun stop() {
        server?.stop(1000, 2000)
        server = null
        _boundPort.value = 0
        Log.i(TAG, "stopped")
    }

    /** 系统分配空闲端口（0 = 随机），用完立即释放，由 Ktor 稍后重新绑定 */
    private fun findAvailablePort(): Int = ServerSocket(0).use { it.localPort }
}
