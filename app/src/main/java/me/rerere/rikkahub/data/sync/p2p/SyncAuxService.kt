package me.rerere.rikkahub.data.sync.p2p

import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import me.rerere.ai.core.ReasoningLevel
import me.rerere.ai.provider.ProviderSetting
import me.rerere.asr.ASRProviderSetting
import me.rerere.rikkahub.data.ai.mcp.McpServerConfig
import me.rerere.rikkahub.data.db.dao.MemoryConsolidationDAO
import me.rerere.rikkahub.data.db.entity.MemoryConsolidationEntity
import me.rerere.rikkahub.data.datastore.SettingsStore
import me.rerere.rikkahub.data.model.Assistant
import me.rerere.rikkahub.data.model.Lorebook
import me.rerere.rikkahub.data.model.PromptInjection
import me.rerere.rikkahub.data.model.QuickMessage
import me.rerere.rikkahub.data.model.Tag
import me.rerere.rikkahub.data.repository.MemoryRepository
import me.rerere.rikkahub.data.skills.SkillManager
import me.rerere.rikkahub.utils.JsonInstant
import me.rerere.search.SearchCommonOptions
import me.rerere.search.SearchServiceOptions
import me.rerere.tts.provider.TTSProviderSetting
import java.io.File
import kotlin.uuid.Uuid

/**
 * 需要同步但不包含沙箱路径配置的应用设置。
 *
 * 字段范围按用户最终确认：只同步模型/助手相关配置，
 * 不同步当前选中的助手（assistantId）、当前选中的模型、界面设置与凭证。
 */
@Serializable
data class SyncableConfigDto(
    val providers: List<ProviderSetting> = emptyList(),
    val favoriteModels: List<Uuid> = emptyList(),
    val assistants: List<Assistant> = emptyList(),
    val assistantTags: List<Tag> = emptyList(),
    val lorebooks: List<Lorebook> = emptyList(),
    val modeInjections: List<PromptInjection.ModeInjection> = emptyList(),
    val quickMessages: List<QuickMessage> = emptyList(),
    val mcpServers: List<McpServerConfig> = emptyList(),
    val memoryModelId: Uuid? = null,
    val memoryModelReasoningLevel: ReasoningLevel = ReasoningLevel.AUTO,
    val titlePrompt: String = "",
    val suggestionPrompt: String = "",
    val searchServices: List<SearchServiceOptions> = emptyList(),
    val searchCommonOptions: SearchCommonOptions = SearchCommonOptions(),
    val searchServiceSelected: Int = 0,
    val ttsProviders: List<TTSProviderSetting> = emptyList(),
    val selectedTTSProviderId: Uuid = Uuid.random(),
    val defaultTTSPlaybackSpeed: Float = 1.0f,
    val asrProviders: List<ASRProviderSetting> = emptyList(),
    val selectedASRProviderId: Uuid? = null,
)

/** 字段组 LWW 标记：ts 与 deviceId 一起裁决，指纹用于对账往返对齐 */
@Serializable
data class FieldStampDto(val fingerprint: String, val ts: Long, val deviceId: String)

/**
 * 配置信封。stamps 为空时按旧版"整份应用"兼容，保证新旧包混用不崩。
 */
@Serializable
data class ConfigEnvelopeDto(
    val json: String,
    val fingerprint: String,
    val stamps: Map<String, FieldStampDto> = emptyMap(),
    val deviceId: String = "",
)

@Serializable
data class MemorySummaryDto(
    val assistantId: String,
    val path: String,
    val updatedAt: Long,
    val fingerprint: String,
)

@Serializable
data class MemorySummariesResponse(val summaries: List<MemorySummaryDto>)

@Serializable
data class MemorySyncDto(
    val assistantId: String,
    val path: String,
    val content: String,
    val updatedAt: Long,
)

@Serializable
data class SkillSummaryDto(
    val path: String,
    val updatedAt: Long,
    val fingerprint: String,
)

@Serializable
data class SkillSummariesResponse(val summaries: List<SkillSummaryDto>)

@Serializable
data class SkillSyncDto(
    val path: String,
    val content: String,
    val updatedAt: Long,
)

/** 一条对话的记忆整理进度：对端拿到后据此跳过已整理的对话，避免两台重复做梦 */
@Serializable
data class ConsolidationProgressDto(
    val conversationId: String,
    val consolidatedAt: Long,
)

@Serializable
data class AuxSummaryDto(
    val configFingerprint: String,
    val memories: List<MemorySummaryDto>,
    val skills: List<SkillSummaryDto>,
    // 带默认值兼容旧包：旧端摘要没有这个字段也不会反序列化失败
    val consolidations: List<ConsolidationProgressDto> = emptyList(),
)

/**
 * 合并两设备的记忆整理进度：同一对话取较大 consolidatedAt，只前进不后退。
 * 交换律 + 幂等：merge(A,B) == merge(B,A)，重复合并结果不变，保证双端收敛且不重复做梦。
 * [local] 中缺失的对话视为从未整理（null）。
 */
internal fun mergeConsolidationProgresses(
    remote: List<ConsolidationProgressDto>,
    local: Map<String, Long?>,
): List<ConsolidationProgressDto> = buildList {
    remote.forEach { r ->
        val l = local[r.conversationId]
        if (l == null || r.consolidatedAt > l) add(r)
    }
}

/**
 * 记忆 / 技能 / 配置同步。
 *
 * 原则：
 * - 配置按字段组 LWW，"最后改动为准"，逐字段裁决，避免整份覆盖把对端新改动冲掉；
 * - assistantId / 当前选中模型 / 界面设置 / 凭证一律不进同步；
 * - 首轮只交换摘要（指纹 + 时间戳），只传真正不同的文件；
 * - 技能只取用户技能目录，内置技能属于沙箱，永不进入同步；
 * - 同一内容在链路上只出现一次 JSON + 一次密文帧。
 */
class SyncAuxService(
    private val settingsStore: SettingsStore,
    private val memoryRepository: MemoryRepository,
    private val skillManager: SkillManager,
    private val status: SyncStatus,
    private val clock: SyncConfigClock,
    private val deviceId: String,
    private val consolidationDao: MemoryConsolidationDAO,
) {
    suspend fun summary(): AuxSummaryDto = AuxSummaryDto(
        configFingerprint = configEnvelope().fingerprint,
        memories = memorySummaries().summaries,
        skills = skillSummaries().summaries,
        consolidations = consolidationProgresses(),
    )

    /** 本机全部记忆整理进度，随摘要一起发给对端 */
    suspend fun consolidationProgresses(): List<ConsolidationProgressDto> =
        consolidationDao.getAllProgress().map { ConsolidationProgressDto(it.conversationId, it.consolidatedAt) }

    /**
     * 采纳对端整理进度：同一对话取两边较新者，只前进不后退。
     * 这样最后使用设备做完梦后，另一台立即认为这些对话已整理，不会重复调用模型。
     * 返回是否有进度被更新。
     */
    suspend fun applyConsolidationProgresses(list: List<ConsolidationProgressDto>): Boolean {
        if (list.isEmpty()) return false
        val local = list.associate { it.conversationId to consolidationDao.getConsolidatedAt(it.conversationId) }
        val toUpsert = mergeConsolidationProgresses(list, local)
        if (toUpsert.isEmpty()) return false
        consolidationDao.upsertAll(toUpsert.map { MemoryConsolidationEntity(it.conversationId, it.consolidatedAt) })
        bump()
        return true
    }

    suspend fun configEnvelope(): ConfigEnvelopeDto {
        val s = settingsStore.settingsFlow.value
        val dto = SyncableConfigDto(
            providers = s.providers,
            favoriteModels = s.favoriteModels,
            assistants = s.assistants,
            assistantTags = s.assistantTags,
            lorebooks = s.lorebooks,
            modeInjections = s.modeInjections.filterIsInstance<PromptInjection.ModeInjection>(),
            quickMessages = s.quickMessages,
            mcpServers = s.mcpServers,
            memoryModelId = s.memoryModelId,
            memoryModelReasoningLevel = s.memoryModelReasoningLevel,
            titlePrompt = s.titlePrompt,
            suggestionPrompt = s.suggestionPrompt,
            searchServices = s.searchServices,
            searchCommonOptions = s.searchCommonOptions,
            searchServiceSelected = s.searchServiceSelected,
            ttsProviders = s.ttsProviders,
            selectedTTSProviderId = s.selectedTTSProviderId,
            defaultTTSPlaybackSpeed = s.defaultTTSPlaybackSpeed,
            asrProviders = s.asrProviders,
            selectedASRProviderId = s.selectedASRProviderId,
        )
        val json = JsonInstant.encodeToString(dto)
        val stamps = configFields(dto).mapValues { (field, fp) ->
            val st = clock.observeLocal(field, fp, deviceId)
            FieldStampDto(st.fingerprint, st.ts, st.deviceId)
        }
        return ConfigEnvelopeDto(json, envelopeFingerprint(json, stamps), stamps, deviceId)
    }

    suspend fun applyConfig(envelope: ConfigEnvelopeDto): Boolean {
        if (envelopeFingerprint(envelope.json, envelope.stamps) != envelope.fingerprint) return false
        val dto = runCatching {
            JsonInstant.decodeFromString<SyncableConfigDto>(envelope.json)
        }.getOrNull() ?: return false

        val legacy = envelope.stamps.isEmpty()
        val fields = configFields(dto)
        val take = fields.mapValues { (field, fp) ->
            val remote = envelope.stamps[field]
            if (remote == null) {
                // 旧包无字段标记：整份对账语义，仅指纹不同才应用
                legacy && fp != clock.get(field).fingerprint
            } else {
                clock.isNewer(remote.ts, remote.deviceId, clock.get(field))
            }
        }

        settingsStore.update { s ->
            s.copy(
                providers = if (take[F_PROVIDERS] == true) dto.providers else s.providers,
                favoriteModels = if (take[F_FAVORITES] == true) dto.favoriteModels else s.favoriteModels,
                assistants = if (take[F_ASSISTANTS] == true) dto.assistants else s.assistants,
                assistantTags = if (take[F_TAGS] == true) dto.assistantTags else s.assistantTags,
                lorebooks = if (take[F_LOREBOOKS] == true) dto.lorebooks else s.lorebooks,
                modeInjections = if (take[F_INJECTIONS] == true) dto.modeInjections else s.modeInjections,
                quickMessages = if (take[F_QUICK] == true) dto.quickMessages else s.quickMessages,
                mcpServers = if (take[F_MCP] == true) dto.mcpServers else s.mcpServers,
                memoryModelId = if (take[F_MEM_MODEL] == true) dto.memoryModelId else s.memoryModelId,
                memoryModelReasoningLevel = if (take[F_MEM_REASON] == true) dto.memoryModelReasoningLevel else s.memoryModelReasoningLevel,
                titlePrompt = if (take[F_TITLE_PROMPT] == true) dto.titlePrompt else s.titlePrompt,
                suggestionPrompt = if (take[F_SUGGEST_PROMPT] == true) dto.suggestionPrompt else s.suggestionPrompt,
                searchServices = if (take[F_SEARCH_SERVICES] == true) dto.searchServices else s.searchServices,
                searchCommonOptions = if (take[F_SEARCH_COMMON] == true) dto.searchCommonOptions else s.searchCommonOptions,
                searchServiceSelected = if (take[F_SEARCH_SELECTED] == true) dto.searchServiceSelected else s.searchServiceSelected,
                ttsProviders = if (take[F_TTS_PROVIDERS] == true) dto.ttsProviders else s.ttsProviders,
                selectedTTSProviderId = if (take[F_TTS_SELECTED] == true) dto.selectedTTSProviderId else s.selectedTTSProviderId,
                defaultTTSPlaybackSpeed = if (take[F_TTS_SPEED] == true) dto.defaultTTSPlaybackSpeed else s.defaultTTSPlaybackSpeed,
                asrProviders = if (take[F_ASR_PROVIDERS] == true) dto.asrProviders else s.asrProviders,
                selectedASRProviderId = if (take[F_ASR_SELECTED] == true) dto.selectedASRProviderId else s.selectedASRProviderId,
                // assistantId / chatModelId / fastModelId / imageGenerationModelId /
                // translateModeId / ocrModelId / 界面设置 / 凭证一律保持本机原值
            )
        }
        // 对齐时钟，避免下次把远端值误判为本地新改动
        fields.forEach { (field, fp) ->
            if (take[field] != true) return@forEach
            val remote = envelope.stamps[field]
            if (remote != null) {
                clock.acceptRemote(field, fp, remote.ts, remote.deviceId)
            } else {
                clock.acceptRemote(field, fp, System.currentTimeMillis(), "")
            }
        }
        bump()
        return true
    }

    suspend fun memorySummaries(): MemorySummariesResponse {
        val s = settingsStore.settingsFlow.value
        val assistantIds = (s.assistants.map { it.id.toString() } + MemoryRepository.GLOBAL_MEMORY_ID).distinct()
        return MemorySummariesResponse(
            assistantIds.flatMap { id ->
                memoryRepository.getFiles(id).map { f ->
                    MemorySummaryDto(id, f.path, f.updatedAt, fingerprint(f.content))
                }
            }
        )
    }

    suspend fun memoryFile(assistantId: String, path: String): MemorySyncDto? {
        val file = memoryRepository.getFile(assistantId, path) ?: return null
        return MemorySyncDto(assistantId, file.path, file.content, file.updatedAt)
    }

    suspend fun applyMemory(dto: MemorySyncDto): Boolean {
        val current = memoryRepository.getFile(dto.assistantId, dto.path)
        // 本地更新则保留本地，避免旧快照把新记忆冲掉
        if (current != null && current.updatedAt > dto.updatedAt) return false
        memoryRepository.upsertSyncedFile(dto.assistantId, dto.path, dto.content, dto.updatedAt)
        bump()
        return true
    }

    suspend fun skillSummaries(): SkillSummariesResponse = SkillSummariesResponse(
        skillFiles().map { (rel, file) ->
            SkillSummaryDto(rel, file.lastModified(), fingerprint(file.readText()))
        }
    )

    suspend fun skillFile(path: String): SkillSyncDto? {
        val file = resolveSkillFile(path) ?: return null
        return SkillSyncDto(path, file.readText(), file.lastModified())
    }

    suspend fun applySkill(dto: SkillSyncDto): Boolean {
        val file = resolveSkillFile(dto.path) ?: return false
        if (file.exists() && file.lastModified() > dto.updatedAt) return false
        runCatching {
            file.parentFile?.mkdirs()
            file.writeText(dto.content)
        }.onFailure { return false }
        bump()
        return true
    }

    // ---------- 配置字段组 ----------

    private fun configFields(d: SyncableConfigDto): Map<String, String> = mapOf(
        F_PROVIDERS to fieldFingerprint(d.providers),
        F_FAVORITES to fieldFingerprint(d.favoriteModels),
        F_ASSISTANTS to fieldFingerprint(d.assistants),
        F_TAGS to fieldFingerprint(d.assistantTags),
        F_LOREBOOKS to fieldFingerprint(d.lorebooks),
        F_INJECTIONS to fieldFingerprint(d.modeInjections),
        F_QUICK to fieldFingerprint(d.quickMessages),
        F_MCP to fieldFingerprint(d.mcpServers),
        F_MEM_MODEL to fieldFingerprint(d.memoryModelId),
        F_MEM_REASON to fieldFingerprint(d.memoryModelReasoningLevel),
        F_TITLE_PROMPT to fieldFingerprint(d.titlePrompt),
        F_SUGGEST_PROMPT to fieldFingerprint(d.suggestionPrompt),
        F_SEARCH_SERVICES to fieldFingerprint(d.searchServices),
        F_SEARCH_COMMON to fieldFingerprint(d.searchCommonOptions),
        F_SEARCH_SELECTED to fieldFingerprint(d.searchServiceSelected),
        F_TTS_PROVIDERS to fieldFingerprint(d.ttsProviders),
        F_TTS_SELECTED to fieldFingerprint(d.selectedTTSProviderId),
        F_TTS_SPEED to fieldFingerprint(d.defaultTTSPlaybackSpeed),
        F_ASR_PROVIDERS to fieldFingerprint(d.asrProviders),
        F_ASR_SELECTED to fieldFingerprint(d.selectedASRProviderId),
    )

    private inline fun <reified T> fieldFingerprint(value: T): String =
        fingerprint(JsonInstant.encodeToString(value))

    /** 指纹包含字段时钟，任一端改动后 configFingerprint 必然变化，触发对账 */
    private fun envelopeFingerprint(json: String, stamps: Map<String, FieldStampDto>): String {
        val material = json + "|" + stamps.entries
            .sortedBy { it.key }
            .joinToString(";") { "${it.key}:${it.value.ts}:${it.value.deviceId}" }
        return fingerprint(material)
    }

    private suspend fun skillFiles(): List<Pair<String, File>> {
        val root = skillManager.getSkillsDir()
        return root.walkTopDown()
            .maxDepth(8)
            .filter { it.isFile && !it.name.startsWith(".") }
            .mapNotNull { file ->
                val rel = file.relativeTo(root).path.replace(File.separatorChar, '/')
                if (SandboxGuard.canSync("skills/$rel", false, false)) rel to file else null
            }
            .toList()
    }

    private fun resolveSkillFile(path: String): File? {
        if (path.isBlank() || path.startsWith("/") || path.contains("\\")) return null
        if (!SandboxGuard.canSync("skills/$path", false, false)) return null
        val root = skillManager.getSkillsDir()
        val file = File(root, path)
        return runCatching {
            if (file.canonicalPath.startsWith(root.canonicalPath)) file else null
        }.getOrNull()
    }

    private fun fingerprint(text: String): String =
        FileSync.sha256(text.toByteArray(Charsets.UTF_8)).take(32)

    private fun bump() {
        status.update { s ->
            s.copy(stats = s.stats.copy(auxItemsApplied = s.stats.auxItemsApplied + 1))
        }
    }

    private companion object {
        const val F_PROVIDERS = "providers"
        const val F_FAVORITES = "favoriteModels"
        const val F_ASSISTANTS = "assistants"
        const val F_TAGS = "assistantTags"
        const val F_LOREBOOKS = "lorebooks"
        const val F_INJECTIONS = "modeInjections"
        const val F_QUICK = "quickMessages"
        const val F_MCP = "mcpServers"
        const val F_MEM_MODEL = "memoryModelId"
        const val F_MEM_REASON = "memoryModelReasoningLevel"
        const val F_TITLE_PROMPT = "titlePrompt"
        const val F_SUGGEST_PROMPT = "suggestionPrompt"
        const val F_SEARCH_SERVICES = "searchServices"
        const val F_SEARCH_COMMON = "searchCommonOptions"
        const val F_SEARCH_SELECTED = "searchServiceSelected"
        const val F_TTS_PROVIDERS = "ttsProviders"
        const val F_TTS_SELECTED = "selectedTTSProviderId"
        const val F_TTS_SPEED = "defaultTTSPlaybackSpeed"
        const val F_ASR_PROVIDERS = "asrProviders"
        const val F_ASR_SELECTED = "selectedASRProviderId"
    }
}
