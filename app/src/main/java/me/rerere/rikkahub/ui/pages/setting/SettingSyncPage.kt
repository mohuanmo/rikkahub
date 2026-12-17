package me.rerere.rikkahub.ui.pages.setting

import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.LargeFlexibleTopAppBar
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Switch
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.TextField
import androidx.compose.material3.TextFieldDefaults
import androidx.compose.material3.TopAppBarDefaults
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.input.nestedscroll.nestedScroll
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import kotlinx.coroutines.launch
import kotlin.uuid.Uuid
import me.rerere.rikkahub.R
import me.rerere.rikkahub.data.datastore.SettingsStore
import me.rerere.rikkahub.data.datastore.SyncRole
import me.rerere.rikkahub.data.sync.p2p.SyncClient
import me.rerere.rikkahub.data.sync.p2p.SyncController
import me.rerere.rikkahub.data.sync.p2p.SyncPairingStore
import me.rerere.rikkahub.data.sync.p2p.SyncStatus
import me.rerere.rikkahub.data.repository.ConversationRepository
import me.rerere.rikkahub.ui.components.nav.BackButton
import me.rerere.rikkahub.ui.components.ui.CardGroup
import me.rerere.rikkahub.ui.context.LocalSettings
import me.rerere.rikkahub.ui.theme.CustomColors
import me.rerere.rikkahub.utils.plus
import org.koin.compose.koinInject

/**
 * 双设备局域网同步设置页。
 *
 * 版式完全复用 SettingWebPage：Scaffold + LargeFlexibleTopAppBar + BackButton
 * + nestedScroll + CustomColors.topBarColors，保证与设置页其余页面一致。
 *
 * 安全要点：
 * - 同步总开关默认关闭；
 * - 沙箱内容同步默认禁止，打开必须二次确认；
 * - 关闭沙箱同步时清空确认态，防止「关了再开」绕过确认。
 */
@Composable
fun SettingSyncPage() {
    val settingsStore: SettingsStore = koinInject()
    val syncStatus: SyncStatus = koinInject()
    val syncClient: SyncClient = koinInject()
    val syncController: SyncController = koinInject()
    val pairingStore: SyncPairingStore = koinInject()
    val conversationRepo: ConversationRepository = koinInject()
    val settings = LocalSettings.current
    val sync = settings.syncConfig
    val statusState by syncStatus.state.collectAsStateWithLifecycle()
    val pairingState by pairingStore.state.collectAsStateWithLifecycle()
    val scrollBehavior = TopAppBarDefaults.exitUntilCollapsedScrollBehavior()
    val scope = rememberCoroutineScope()

    var deviceNameText by remember(sync.deviceName) { mutableStateOf(sync.deviceName) }
    var peerNameText by remember(sync.peerName) { mutableStateOf(sync.peerName) }
    var externalPathText by remember(sync.externalWorkspacePath) { mutableStateOf(sync.externalWorkspacePath) }

    // 沙箱同步二次确认弹窗
    var showSandboxConfirm by remember { mutableStateOf(false) }

    // 配对交互状态
    var pairCodeInput by remember { mutableStateOf("") }
    var pairMessage by remember { mutableStateOf("") }
    var showUnpairConfirm by remember { mutableStateOf(false) }

    fun updateSync(transform: (me.rerere.rikkahub.data.datastore.SyncConfig) -> me.rerere.rikkahub.data.datastore.SyncConfig) {
        scope.launch {
            settingsStore.update { s -> s.copy(syncConfig = transform(s.syncConfig)) }
        }
    }

    Scaffold(
        topBar = {
            LargeFlexibleTopAppBar(
                title = { Text(stringResource(R.string.setting_page_sync)) },
                navigationIcon = { BackButton() },
                scrollBehavior = scrollBehavior,
                colors = CustomColors.topBarColors,
            )
        },
        modifier = Modifier.nestedScroll(scrollBehavior.nestedScrollConnection),
        containerColor = CustomColors.topBarColors.containerColor,
    ) { innerPadding ->
        LazyColumn(
            modifier = Modifier.fillMaxSize(),
            contentPadding = innerPadding + PaddingValues(8.dp),
            verticalArrangement = Arrangement.spacedBy(16.dp),
        ) {
            // 总开关 + 说明
            item {
                CardGroup(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(horizontal = 8.dp),
                ) {
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_enable)) },
                        supportingContent = { Text(stringResource(R.string.setting_page_sync_enable_desc)) },
                        trailingContent = {
                            Switch(
                                checked = settings.syncEnabled,
                                onCheckedChange = { checked ->
                                    scope.launch {
                                        settingsStore.update { it.copy(syncEnabled = checked) }
                                        // 开关即时生效：开启立即启动服务，关闭立即停止
                                        if (checked) syncController.start() else syncController.stop()
                                    }
                                },
                            )
                        },
                    )
                    item(
                        headlineContent = {
                            Text(
                                text = stringResource(R.string.setting_page_sync_note),
                                style = MaterialTheme.typography.titleSmall,
                                color = MaterialTheme.colorScheme.primary,
                            )
                        },
                        supportingContent = {
                            Text(
                                text = stringResource(R.string.setting_page_sync_note_desc),
                                style = MaterialTheme.typography.bodySmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant,
                            )
                        },
                    )
                }
            }

            // 设备与角色
            item {
                CardGroup(
                    title = { Text(stringResource(R.string.setting_page_sync_identity)) },
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(horizontal = 8.dp),
                ) {
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_role)) },
                        supportingContent = { Text(stringResource(R.string.setting_page_sync_role_desc)) },
                        trailingContent = {
                            Text(
                                when (sync.role) {
                                    SyncRole.AUTO -> stringResource(R.string.setting_page_sync_role_auto)
                                    SyncRole.PRIMARY -> stringResource(R.string.setting_page_sync_role_primary)
                                    SyncRole.SECONDARY -> stringResource(R.string.setting_page_sync_role_secondary)
                                },
                                style = MaterialTheme.typography.bodyMedium,
                                color = MaterialTheme.colorScheme.primary,
                            )
                        },
                        onClick = {
                            val next = when (sync.role) {
                                SyncRole.AUTO -> SyncRole.PRIMARY
                                SyncRole.PRIMARY -> SyncRole.SECONDARY
                                SyncRole.SECONDARY -> SyncRole.AUTO
                            }
                            updateSync { it.copy(role = next) }
                        },
                    )
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_device_name)) },
                        supportingContent = { Text(stringResource(R.string.setting_page_sync_device_name_desc)) },
                        trailingContent = {
                            TextField(
                                value = deviceNameText,
                                onValueChange = { value ->
                                    deviceNameText = value
                                    updateSync { it.copy(deviceName = value) }
                                },
                                singleLine = true,
                                shape = CircleShape,
                                modifier = Modifier.width(140.dp),
                                colors = TextFieldDefaults.colors(
                                    focusedIndicatorColor = Color.Transparent,
                                    unfocusedIndicatorColor = Color.Transparent,
                                ),
                            )
                        },
                    )
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_peer_name)) },
                        supportingContent = { Text(stringResource(R.string.setting_page_sync_peer_name_desc)) },
                        trailingContent = {
                            TextField(
                                value = peerNameText,
                                onValueChange = { value ->
                                    peerNameText = value
                                    updateSync { it.copy(peerName = value) }
                                },
                                singleLine = true,
                                shape = CircleShape,
                                modifier = Modifier.width(140.dp),
                                colors = TextFieldDefaults.colors(
                                    focusedIndicatorColor = Color.Transparent,
                                    unfocusedIndicatorColor = Color.Transparent,
                                ),
                            )
                        },
                    )
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_port_auto)) },
                        supportingContent = { Text(stringResource(R.string.setting_page_sync_port_desc)) },
                        trailingContent = {
                            Text(
                                text = if (statusState.selfPort > 0) statusState.selfPort.toString() else "—",
                                style = MaterialTheme.typography.bodyMedium,
                                color = MaterialTheme.colorScheme.primary,
                            )
                        },
                    )
                }
            }

            // 设备配对与身份确认（安全门禁）
            item {
                CardGroup(
                    title = { Text(stringResource(R.string.setting_page_sync_pair_group)) },
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(horizontal = 8.dp),
                ) {
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_pair_desc)) },
                        supportingContent = { Text(stringResource(R.string.setting_page_sync_pair_auth_note)) },
                    )
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_pair_self_id)) },
                        supportingContent = {
                            Text(
                                text = pairingState.selfId.ifBlank { "—" },
                                style = MaterialTheme.typography.bodySmall,
                            )
                        },
                    )
                    item(
                        headlineContent = {
                            Text(
                                text = stringResource(
                                    if (pairingState.paired) R.string.setting_page_sync_pair_paired_yes
                                    else R.string.setting_page_sync_pair_paired_no
                                ),
                                color = if (pairingState.paired) MaterialTheme.colorScheme.primary
                                else MaterialTheme.colorScheme.error,
                            )
                        },
                        supportingContent = {
                            if (pairingState.paired) {
                                Text("${pairingState.peerName}  ·  ${stringResource(R.string.setting_page_sync_pair_id_short)} ${pairingState.peerId.take(8)}")
                            } else {
                                Text(stringResource(R.string.setting_page_sync_pair_identity_hint))
                            }
                        },
                        trailingContent = {
                            if (pairingState.paired) {
                                TextButton(onClick = { showUnpairConfirm = true }) {
                                    Text(stringResource(R.string.setting_page_sync_pair_clear))
                                }
                            }
                        },
                    )
                    // A 端：发起配对，显示 6 位码
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_pair_start)) },
                        supportingContent = {
                            if (pairingState.code.isNotBlank()) {
                                val remain = ((pairingState.codeExpiresAt - System.currentTimeMillis()) / 1000).coerceAtLeast(0)
                                Text(stringResource(R.string.setting_page_sync_pair_waiting) + "  ·  ${remain}s")
                            } else {
                                Text(stringResource(R.string.setting_page_sync_pair_start_desc))
                            }
                        },
                        trailingContent = {
                            Button(onClick = {
                                pairMessage = ""
                                pairingStore.beginPairing()
                            }) {
                                Text(stringResource(R.string.setting_page_sync_pair_start))
                            }
                        },
                    )
                    if (pairingState.code.isNotBlank()) {
                        item(
                            headlineContent = {
                                Text(
                                    text = pairingState.code.chunked(1).joinToString(" "),
                                    style = MaterialTheme.typography.headlineLarge,
                                    color = MaterialTheme.colorScheme.primary,
                                )
                            },
                        )
                    }
                    // B 端：输入对端显示的配对码
                    item {
                        OutlinedTextField(
                            value = pairCodeInput,
                            onValueChange = { if (it.length <= 6) pairCodeInput = it.filter { c -> c.isDigit() } },
                            label = { Text(stringResource(R.string.setting_page_sync_pair_code_hint)) },
                            singleLine = true,
                            modifier = Modifier.fillMaxWidth(),
                        )
                    }
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_pair_submit)) },
                        trailingContent = {
                            Button(
                                onClick = {
                                    scope.launch {
                                        val (msg, _) = syncClient.pairWithPeer(pairCodeInput.trim())
                                        pairMessage = msg
                                        pairCodeInput = ""
                                    }
                                },
                                enabled = pairCodeInput.length == 6,
                            ) {
                                Text(stringResource(R.string.setting_page_sync_pair_submit))
                            }
                        },
                        supportingContent = { if (pairMessage.isNotBlank()) Text(pairMessage) },
                    )
                }
            }

            // 沙箱与外部目录（安全红线）
            item {
                CardGroup(
                    title = { Text(stringResource(R.string.setting_page_sync_sandbox_group)) },
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(horizontal = 8.dp),
                ) {
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_sandbox)) },
                        supportingContent = { Text(stringResource(R.string.setting_page_sync_sandbox_desc)) },
                        trailingContent = {
                            Switch(
                                checked = sync.sandboxSyncEnabled,
                                onCheckedChange = { checked ->
                                    if (checked) {
                                        // 打开必须二次确认
                                        showSandboxConfirm = true
                                    } else {
                                        // 关闭时清空确认态，防止绕过
                                        updateSync {
                                            it.copy(sandboxSyncEnabled = false, sandboxConfirmed = false)
                                        }
                                    }
                                },
                            )
                        },
                    )
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_external_workspace)) },
                        supportingContent = { Text(stringResource(R.string.setting_page_sync_external_workspace_desc)) },
                        trailingContent = {
                            Switch(
                                checked = sync.preferExternalWorkspace,
                                onCheckedChange = { checked ->
                                    updateSync { it.copy(preferExternalWorkspace = checked) }
                                },
                            )
                        },
                    )
                    if (sync.preferExternalWorkspace) {
                        item(
                            headlineContent = { Text(stringResource(R.string.setting_page_sync_external_path)) },
                            supportingContent = { Text(stringResource(R.string.setting_page_sync_external_path_desc)) },
                        )
                        item {
                            OutlinedTextField(
                                value = externalPathText,
                                onValueChange = { value ->
                                    externalPathText = value
                                    updateSync { it.copy(externalWorkspacePath = value) }
                                },
                                label = { Text(stringResource(R.string.setting_page_sync_external_path)) },
                                singleLine = true,
                                modifier = Modifier.fillMaxWidth(),
                                enabled = true,
                            )
                        }
                    }
                }
            }

            // 连接状态
            item {
                CardGroup(
                    title = { Text(stringResource(R.string.setting_page_sync_status_group)) },
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(horizontal = 8.dp),
                ) {
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_self)) },
                        supportingContent = {
                            Text("${statusState.selfName}  ·  ${stringResource(R.string.setting_page_sync_port_auto)} ${if (statusState.selfPort > 0) statusState.selfPort else "—"}")
                        },
                    )
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_peers)) },
                        supportingContent = {
                            val idLabel = stringResource(R.string.setting_page_sync_pair_id_short)
                            if (statusState.peers.isEmpty()) {
                                Text(stringResource(R.string.setting_page_sync_peers_empty))
                            } else {
                                Text(statusState.peers.joinToString("\n") { p ->
                                    val trusted = pairingState.paired && p.deviceId == pairingState.peerId
                                    val mark = if (trusted) " ✓" else ""
                                    "${p.name}  ${p.address}:${p.port}$mark\n  $idLabel ${p.deviceId.take(12).ifBlank { "—" }}"
                                })
                            }
                        },
                    )
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_heartbeat)) },
                        trailingContent = {
                            Text(
                                text = stringResource(
                                    if (statusState.peerAlive) R.string.setting_page_sync_heartbeat_ok
                                    else R.string.setting_page_sync_heartbeat_bad
                                ),
                                color = if (statusState.peerAlive) MaterialTheme.colorScheme.primary
                                else MaterialTheme.colorScheme.error,
                            )
                        },
                    )
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_progress)) },
                        supportingContent = {
                            val p = statusState.progress
                            val phaseText = when (p.phase) {
                                SyncStatus.SyncPhase.IDLE -> stringResource(R.string.setting_page_sync_progress_idle)
                                SyncStatus.SyncPhase.SUMMARY -> stringResource(R.string.setting_page_sync_progress_summary)
                                SyncStatus.SyncPhase.DIFF -> stringResource(R.string.setting_page_sync_progress_diff)
                                SyncStatus.SyncPhase.PULL -> stringResource(R.string.setting_page_sync_progress_pull)
                                SyncStatus.SyncPhase.PUSH -> stringResource(R.string.setting_page_sync_progress_push)
                                SyncStatus.SyncPhase.VERIFY -> stringResource(R.string.setting_page_sync_progress_verify)
                                SyncStatus.SyncPhase.DONE -> stringResource(R.string.setting_page_sync_progress_done)
                                SyncStatus.SyncPhase.ERROR -> stringResource(R.string.setting_page_sync_progress_error)
                            }
                            val percent = p.percent.coerceIn(0, 100)
                            Column(verticalArrangement = Arrangement.spacedBy(4.dp)) {
                                // 第一行：百分比 · 阶段 · 细阶段标签（简洁）
                                Text(
                                    "${stringResource(R.string.setting_page_sync_progress_percent, percent)} · " +
                                        phaseText + if (p.stage.isNotBlank()) " · ${p.stage}" else ""
                                )
                                // 第二行：当前处理项 / 并发路数（详细，设置页是详情页）
                                val extra = buildList {
                                    if (p.currentItem.isNotBlank()) add(p.currentItem)
                                    if (p.activeWorkers > 1) add("${p.activeWorkers} 路并行")
                                    if (p.detail.isNotBlank() && p.detail != p.currentItem) add(p.detail)
                                }.joinToString(" · ")
                                if (extra.isNotBlank()) {
                                    Text(
                                        extra,
                                        style = MaterialTheme.typography.bodySmall,
                                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                                    )
                                }
                                LinearProgressIndicator(
                                    progress = { percent / 100f },
                                    modifier = Modifier.fillMaxWidth(),
                                )
                            }
                        },
                    )
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_role_state)) },
                        trailingContent = {
                            Text(
                                text = stringResource(
                                    if (statusState.isActive) R.string.setting_page_sync_state_active
                                    else R.string.setting_page_sync_state_standby
                                ) + "  ·  ${stringResource(R.string.setting_page_sync_epoch)} ${statusState.epoch}"
                            )
                        },
                    )
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_last_sync)) },
                        supportingContent = {
                            val ts = statusState.stats.lastSyncAt
                            Text(
                                if (ts <= 0L) stringResource(R.string.setting_page_sync_last_sync_never)
                                else java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss", java.util.Locale.getDefault())
                                    .format(java.util.Date(ts)) +
                                    "  ·  " + stringResource(
                                        R.string.setting_page_sync_last_sync_done,
                                        statusState.diffs.size,
                                    )
                            )
                        },
                    )
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_diff)) },
                        supportingContent = {
                            val pending = statusState.diffs.filter { it.kind != SyncStatus.DiffKind.IN_SYNC }
                            if (pending.isEmpty()) {
                                Text(stringResource(R.string.setting_page_sync_diff_empty))
                            } else {
                                val labelMissingSelf = stringResource(R.string.setting_page_sync_diff_missing_self)
                                val labelMissingPeer = stringResource(R.string.setting_page_sync_diff_missing_peer)
                                val labelContent = stringResource(R.string.setting_page_sync_diff_content)
                                val labelMeta = stringResource(R.string.setting_page_sync_diff_meta)
                                val labelSelection = stringResource(R.string.setting_page_sync_diff_selection)
                                Text(pending.joinToString("\n") { d ->
                                    val kindText = when (d.kind) {
                                        SyncStatus.DiffKind.MISSING_ON_SELF -> labelMissingSelf
                                        SyncStatus.DiffKind.MISSING_ON_PEER -> labelMissingPeer
                                        SyncStatus.DiffKind.CONTENT_DIFF -> labelContent
                                        SyncStatus.DiffKind.META_DIFF -> labelMeta
                                        SyncStatus.DiffKind.SELECTION_DIFF -> labelSelection
                                        SyncStatus.DiffKind.IN_SYNC -> ""
                                    }
                                    "$kindText: ${d.title} (${d.nodeCount})"
                                })
                            }
                        },
                    )
                    if (statusState.pendingDeletes.isNotEmpty()) {
                        item {
                            Text(
                                stringResource(R.string.setting_page_sync_delete_notice),
                                style = MaterialTheme.typography.titleSmall,
                                color = MaterialTheme.colorScheme.error,
                            )
                            statusState.pendingDeletes.forEach { notice ->
                                Column(verticalArrangement = Arrangement.spacedBy(4.dp)) {
                                    Text(
                                        "${notice.fromDevice}: ${notice.title}",
                                        style = MaterialTheme.typography.bodyMedium,
                                    )
                                    Row {
                                        TextButton(
                                            onClick = {
                                                scope.launch {
                                                    runCatching {
                                                        val conv = conversationRepo.getConversationById(
                                                            Uuid.parse(notice.conversationId)
                                                        )
                                                        if (conv != null) {
                                                            conversationRepo.deleteConversation(conv, reportDelete = false)
                                                        }
                                                    }
                                                    syncStatus.removeDeleteNotice(notice.conversationId)
                                                }
                                            },
                                        ) {
                                            Text(stringResource(R.string.setting_page_sync_delete_confirm))
                                        }
                                        TextButton(
                                            onClick = { syncStatus.removeDeleteNotice(notice.conversationId) },
                                        ) {
                                            Text(stringResource(R.string.setting_page_sync_delete_ignore))
                                        }
                                    }
                                }
                            }
                        }
                    }
                    item(
                        headlineContent = { Text(stringResource(R.string.setting_page_sync_now)) },
                        supportingContent = { Text(stringResource(R.string.setting_page_sync_now_desc)) },
                        trailingContent = {
                            Button(
                                onClick = { syncClient.reconcileNow() },
                                enabled = settings.syncEnabled && !statusState.syncing,
                            ) {
                                Text(
                                    stringResource(
                                        if (statusState.syncing) R.string.setting_page_sync_now_running
                                        else R.string.setting_page_sync_now,
                                    )
                                )
                            }
                        },
                    )
                }
            }
        }
    }

    // 沙箱同步二次确认弹窗
    if (showSandboxConfirm) {
        AlertDialog(
            onDismissRequest = { showSandboxConfirm = false },
            title = { Text(stringResource(R.string.setting_page_sync_sandbox_confirm_title)) },
            text = { Text(stringResource(R.string.setting_page_sync_sandbox_confirm_desc)) },
            confirmButton = {
                TextButton(
                    onClick = {
                        updateSync {
                            it.copy(sandboxSyncEnabled = true, sandboxConfirmed = true)
                        }
                        showSandboxConfirm = false
                    },
                ) {
                    Text(stringResource(R.string.setting_page_sync_sandbox_confirm_ok))
                }
            },
            dismissButton = {
                TextButton(onClick = { showSandboxConfirm = false }) {
                    Text(stringResource(R.string.cancel))
                }
            },
        )
    }

    // 解除配对二次确认
    if (showUnpairConfirm) {
        AlertDialog(
            onDismissRequest = { showUnpairConfirm = false },
            title = { Text(stringResource(R.string.setting_page_sync_pair_clear_title)) },
            text = { Text(stringResource(R.string.setting_page_sync_pair_clear_desc)) },
            confirmButton = {
                TextButton(
                    onClick = {
                        pairingStore.clear()
                        pairMessage = ""
                        showUnpairConfirm = false
                    },
                ) {
                    Text(stringResource(R.string.setting_page_sync_pair_clear))
                }
            },
            dismissButton = {
                TextButton(onClick = { showUnpairConfirm = false }) {
                    Text(stringResource(R.string.cancel))
                }
            },
        )
    }
}
