package me.rerere.rikkahub.di

import me.rerere.rikkahub.AppScope
import me.rerere.rikkahub.data.datastore.SettingsStore
import me.rerere.rikkahub.data.db.AppDatabase
import me.rerere.rikkahub.data.repository.ConversationRepository
import me.rerere.rikkahub.data.repository.MemoryRepository
import me.rerere.rikkahub.data.skills.SkillManager
import me.rerere.rikkahub.data.sync.p2p.FailoverController
import me.rerere.rikkahub.data.sync.p2p.SyncAuxService
import me.rerere.rikkahub.data.sync.p2p.SyncConfigClock
import me.rerere.rikkahub.data.sync.p2p.SyncClient
import me.rerere.rikkahub.data.sync.p2p.SyncController
import me.rerere.rikkahub.data.sync.p2p.SyncDiscovery
import me.rerere.rikkahub.data.sync.p2p.SyncEventConsumer
import me.rerere.rikkahub.data.sync.p2p.SyncHeartbeatClient
import me.rerere.rikkahub.data.sync.p2p.SyncPairingStore
import me.rerere.rikkahub.data.sync.p2p.SyncMergeService
import me.rerere.rikkahub.data.sync.p2p.SyncMirror
import me.rerere.rikkahub.data.sync.p2p.SyncRepository
import me.rerere.rikkahub.data.sync.p2p.SyncServer
import me.rerere.rikkahub.data.sync.p2p.SyncStatus
import org.koin.dsl.module

/**
 * 双设备同步的依赖注入。
 *
 * 全部单例；同步本身默认关闭（Settings.syncEnabled=false），
 * 这里只负责构造对象，不主动启动任何服务（启动在 RikkaHubApp.startSyncIfEnabled）。
 */
val syncModule = module {
    single {
        SyncRepository(
            dao = get<AppDatabase>().syncDao(),
            config = { get<SettingsStore>().settingsFlow.value.syncConfig },
            deviceName = {
                val cfg = get<SettingsStore>().settingsFlow.value.syncConfig
                cfg.deviceName.ifBlank { android.os.Build.MODEL }
            },
            enabled = { get<SettingsStore>().settingsFlow.value.syncEnabled },
        )
    }

    single<me.rerere.rikkahub.data.sync.p2p.SyncDeleteReporter> { get<SyncRepository>() }

    single { SyncDiscovery(context = get()) }

    // 设备身份与配对：独立 SharedPreferences，不进 Settings、不进备份
    single { SyncPairingStore(context = get()) }

    single { SyncHeartbeatClient(discovery = get(), pairingStore = get()) }

    single { SyncStatus() }

    single { me.rerere.rikkahub.data.sync.p2p.SyncImageResolver(context = get()) }

    single {
        SyncMergeService(
            conversationDAO = get<AppDatabase>().conversationDao(),
            conversationRepo = get<ConversationRepository>(),
            settingsStore = get(),
            status = get(),
            imageResolver = get<me.rerere.rikkahub.data.sync.p2p.SyncImageResolver>(),
            localMigrationStore = me.rerere.rikkahub.data.sync.p2p.SharedPrefsLocalMigrationStore(context = get()),
        )
    }

    single { SyncConfigClock(context = get()) }

    single {
        SyncAuxService(
            settingsStore = get(),
            memoryRepository = get(),
            skillManager = get(),
            status = get(),
            clock = get(),
            deviceId = get<SyncPairingStore>().selfId,
            consolidationDao = get<me.rerere.rikkahub.data.db.AppDatabase>().memoryConsolidationDao(),
        )
    }

    single { SyncServer() }

    single {
        SyncClient(
            scope = get<AppScope>(),
            discovery = get(),
            mergeService = get(),
            auxService = get(),
            repository = get(),
            settingsStore = get(),
            status = get(),
            pairingStore = get(),
            isActiveProvider = { get<FailoverController>().state.value.isActive },
        )
    }

    single {
        SyncMirror(
            repository = get(),
            settingsStore = get(),
            scope = get<AppScope>(),
            client = get(),
        )
    }

    // 事件消费端：依赖 ChatService（其内部持有会话管理器），用 lazy 避免构造期循环依赖
    single {
        SyncEventConsumer(
            chatService = get(),
            client = get(),
            status = get(),
            // scope 参数是接口 CoroutineScope，Koin 里只注册了 AppScope 具体类。
            // 这里必须显式 get<AppScope>()，裸 get() 会推断成 CoroutineScope 导致
            // NoDefinitionFoundException，启动即崩溃。
            scope = get<AppScope>(),
        )
    }

    single {
        FailoverController(
            scope = get<AppScope>(),
            selfName = {
                val cfg = get<SettingsStore>().settingsFlow.value.syncConfig
                cfg.deviceName.ifBlank { android.os.Build.MODEL }
            },
            role = { get<SettingsStore>().settingsFlow.value.syncConfig.role },
            timeoutSec = {
                val cfg = get<SettingsStore>().settingsFlow.value.syncConfig
                cfg.heartbeatTimeoutPrimarySec to cfg.heartbeatTimeoutSecondarySec
            },
            // 真实 HTTP 心跳：签名 + AES-GCM 密文探活，响应解不出来就是不可达
            heartbeat = { get<SyncHeartbeatClient>().ping() },
            // 接管后立即补差；对未完成会话写续写标记，通知双方重新对账
            onTakeover = { newEpoch ->
                get<SyncStatus>().update { it.copy(epoch = newEpoch, isActive = true) }
                get<SyncClient>().takeover(newEpoch)
            },
        )
    }

    /** 生命周期控制器：设置页开关与 App 启动共用，保证开关即时生效 */
    single {
        SyncController(
            context = get(),
            scope = get<AppScope>(),
            settingsStore = get(),
            syncServer = get(),
            discovery = get(),
            client = get(),
            pairingStore = get(),
            repository = get(),
            mergeService = get(),
            auxService = get(),
            status = get(),
            failover = get(),
            eventConsumer = get(),
        )
    }
}
