package org.aether.data.sync

import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant
import kotlinx.datetime.TimeZone
import kotlinx.datetime.utc
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.aether.common.Result
import org.aether.common.geo.H3Index
import org.aether.common.geo.H3
import org.aether.model.*
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.nio.channels.FileChannel
import java.security.MessageDigest
import java.util.concurrent.Executors
import java.util.zip.GZIPInputStream
import java.util.zip.GZIPOutputStream

/**
 * Manages offline packs for offline-first operation.
 * Handles pack creation, validation, storage, and application.
 */
class OfflinePackManager(
    private val storageDir: File,
    private val aggregatorClient: AggregatorClient,
    private val deltaApplier: DeltaApplier,
    private val config: OfflinePackManagerConfig
) {

    private val json = Json { ignoreUnknownKeys = true }
    private val ioScope = Executors.newSingleThreadExecutor().asCoroutineDispatcher()
    private val activePacks = MutableStateFlow<Map<String, OfflinePackInfo>>(emptyMap())
    private val downloadProgress = MutableStateFlow<Map<String, DownloadProgress>>(emptyMap())

    val packs: StateFlow<Map<String, OfflinePackInfo>> = activePacks
    val progress: StateFlow<Map<String, DownloadProgress>> = downloadProgress

    init {
        storageDir.mkdirs()
        loadExistingPacks()
    }

    /**
     * Request and download an offline pack for the given regions and time range.
     */
    suspend fun requestOfflinePack(
        packId: String,
        regions: List<GeoRegion>,
        timeRange: TimeRange,
        token: String
    ): Result<OfflinePackInfo, PackError> {
        val request = OfflinePackRequest(
            packId = packId,
            regions = regions,
            timeRange = timeRange,
            includeEntities = true,
            includeTracks = true,
            includeEvents = true,
            includeZones = true,
            includeSourceRegistry = true,
            maxSizeBytes = config.maxPackSizeBytes,
            compression = config.defaultCompression
        )

        // Update progress
        updateProgress(packId, DownloadProgress(packId, 0, 0, DownloadStatus.DOWNLOADING, null))

        return try {
            val pack = aggregatorClient.downloadOfflinePack(request, token)
            
            // Validate pack
            val validation = validatePack(pack)
            if (validation.isFailure) {
                updateProgress(packId, DownloadProgress(packId, 0, 0, DownloadStatus.FAILED, validation.errorOrNull()?.message))
                return Result.failure(validation.errorOrNull()!!)
            }

            // Save to disk
            savePack(pack)

            // Update active packs
            val info = OfflinePackInfo(
                packId = pack.packId,
                version = pack.version,
                createdAt = pack.createdAt,
                expiresAt = pack.expiresAt,
                regions = pack.regions,
                timeRange = pack.timeRange,
                metadata = pack.metadata,
                filePath = getPackFile(packId).absolutePath,
                status = PackStatus.READY,
                lastAccessed = Clock.System.now().instant()
            )
            activePacks.value = activePacks.value + (packId to info)
            updateProgress(packId, DownloadProgress(packId, pack.metadata.compressedSize, pack.metadata.compressedSize, DownloadStatus.COMPLETED, null))

            Result.success(info)
        } catch (e: Exception) {
            updateProgress(packId, DownloadProgress(packId, 0, 0, DownloadStatus.FAILED, e.message))
            Result.failure(PackError.DownloadFailed(e.message ?: "Unknown error"))
        }
    }

    /**
     * Apply an offline pack to local stores.
     */
    suspend fun applyOfflinePack(packId: String): Result<Long, PackError> {
        val info = activePacks.value[packId]
            ?: return Result.failure(PackError.PackNotFound(packId))

        if (info.status == PackStatus.EXPIRED) {
            return Result.failure(PackError.PackExpired(packId))
        }

        val file = File(info.filePath)
        if (!file.exists()) {
            return Result.failure(PackError.FileMissing(packId))
        }

        // Load pack from disk
        val pack = loadPack(packId)
            ?: return Result.failure(PackError.CorruptedPack(packId))

        // Apply via delta applier
        val result = deltaApplier.applyOfflinePack(pack)
        return result.mapError { deltaError ->
            PackError.ApplicationFailed(deltaError.toString())
        }.onSuccess { version ->
            // Update pack info
            val updatedInfo = info.copy(
                status = PackStatus.APPLIED,
                lastAccessed = Clock.System.now().instant()
            )
            activePacks.value = activePacks.value + (packId to updatedInfo)
        }
    }

    /**
     * Create an offline pack from local world state (for sharing/backup).
     */
    suspend fun createOfflinePack(
        packId: String,
        regions: List<GeoRegion>,
        timeRange: TimeRange
    ): Result<OfflinePackInfo, PackError> {
        // This would gather data from local stores
        // For now, return not implemented
        return Result.failure(PackError.NotImplemented("Local pack creation not implemented"))
    }

    /**
     * Delete an offline pack.
     */
    suspend fun deleteOfflinePack(packId: String): Result<Unit, PackError> {
        val info = activePacks.value.remove(packId)
        info?.let {
            File(it.filePath).delete()
            File(it.filePath + ".meta").delete()
        }
        downloadProgress.value = downloadProgress.value - packId
        return Result.success(Unit)
    }

    /**
     * Clean up expired packs.
     */
    suspend fun cleanupExpiredPacks(): Int {
        var cleaned = 0
        val now = Clock.System.now().instant()
        activePacks.value.entries.forEach { (packId, info) ->
            if (info.expiresAt < now || info.status == PackStatus.EXPIRED) {
                deleteOfflinePack(packId)
                cleaned++
            }
        }
        return cleaned
    }

    /**
     * Get pack info.
     */
    fun getPackInfo(packId: String): OfflinePackInfo? = activePacks.value[packId]

    /**
     * List all packs.
     */
    fun listPacks(): List<OfflinePackInfo> = activePacks.value.values.toList()

    /**
     * Check if a region/time range is covered by existing packs.
     */
    fun isCovered(regions: List<GeoRegion>, timeRange: TimeRange): Boolean {
        return activePacks.value.values.any { info ->
            info.status == PackStatus.READY &&
            info.expiresAt > Clock.System.now().instant() &&
            regions.all { r -> info.regions.any { it.regionId == r.regionId } } &&
            info.timeRange.start <= timeRange.start &&
            info.timeRange.end >= timeRange.end
        }
    }

    private fun loadExistingPacks() {
        storageDir.listFiles()?.filter { it.extension == "pack" }?.forEach { file ->
            val packId = file.nameWithoutExtension
            val metaFile = File(file.absolutePath + ".meta")
            if (metaFile.exists()) {
                try {
                    val metaJson = metaFile.readText()
                    val info = json.decodeFromString<OfflinePackInfo>(metaJson)
                    val status = if (info.expiresAt < Clock.System.now().instant()) PackStatus.EXPIRED else info.status
                    activePacks.value = activePacks.value + (packId to info.copy(status = status))
                } catch (e: Exception) {
                    // Corrupted meta, delete
                    file.delete()
                    metaFile.delete()
                }
            }
        }
    }

    private fun validatePack(pack: OfflinePack): Result<Unit, PackError> {
        // Check checksum
        val checksum = calculateChecksum(pack.data)
        if (checksum != pack.metadata.checksum) {
            return Result.failure(PackError.ChecksumMismatch(pack.metadata.checksum, checksum))
        }

        // Check expiration
        if (pack.expiresAt < Clock.System.now().instant()) {
            return Result.failure(PackError.PackExpired(pack.packId))
        }

        // Check size
        if (pack.metadata.compressedSize > config.maxPackSizeBytes) {
            return Result.failure(PackError.PackTooLarge(pack.metadata.compressedSize, config.maxPackSizeBytes))
        }

        // Verify data can be decompressed
        try {
            decompress(pack.data, pack.metadata.compression ?: CompressionType.NONE)
        } catch (e: Exception) {
            return Result.failure(PackError.CorruptedPack("Decompression failed: ${e.message}"))
        }

        return Result.success(Unit)
    }

    private fun savePack(pack: OfflinePack) {
        val file = getPackFile(pack.packId)
        val metaFile = File(file.absolutePath + ".meta")

        // Write pack data
        FileOutputStream(file).use { out ->
            out.write(pack.data)
        }

        // Write metadata
        val info = OfflinePackInfo(
            packId = pack.packId,
            version = pack.version,
            createdAt = pack.createdAt,
            expiresAt = pack.expiresAt,
            regions = pack.regions,
            timeRange = pack.timeRange,
            metadata = pack.metadata,
            filePath = file.absolutePath,
            status = PackStatus.READY,
            lastAccessed = Clock.System.now().instant()
        )
        FileOutputStream(metaFile).use { out ->
            out.write(json.encodeToString(info).toByteArray())
        }
    }

    private fun loadPack(packId: String): OfflinePack? {
        val file = getPackFile(packId)
        if (!file.exists()) return null

        try {
            val data = file.readBytes()
            val metaFile = File(file.absolutePath + ".meta")
            val metaJson = metaFile.readText()
            val info = json.decodeFromString<OfflinePackInfo>(metaJson)

            return OfflinePack(
                packId = pack.packId,
                version = info.version,
                createdAt = info.createdAt,
                expiresAt = info.expiresAt,
                regions = info.regions,
                timeRange = info.timeRange,
                entities = emptyList(), // Would deserialize from data
                tracks = emptyList(),
                events = emptyList(),
                zones = emptyList(),
                sourceRegistry = null,
                metadata = info.metadata,
                data = data
            )
        } catch (e: Exception) {
            return null
        }
    }

    private fun getPackFile(packId: String): File = File(storageDir, "$packId.pack")

    private fun updateProgress(packId: String, progress: DownloadProgress) {
        downloadProgress.value = downloadProgress.value + (packId to progress)
    }

    private fun calculateChecksum(data: ByteArray): String {
        return MessageDigest.getInstance("SHA-256")
            .digest(data)
            .joinToString("") { "%02x".format(it) }
    }

    private fun decompress(data: ByteArray, type: CompressionType): ByteArray {
        return when (type) {
            CompressionType.NONE -> data
            CompressionType.GZIP -> GZIPInputStream(java.io.ByteArrayInputStream(data)).readAllBytes()
            CompressionType.ZSTD -> throw UnsupportedOperationException("ZSTD not implemented")
            CompressionType.LZ4 -> throw UnsupportedOperationException("LZ4 not implemented")
        }
    }
}

data class OfflinePackManagerConfig(
    val maxPackSizeBytes: Long = 500 * 1024 * 1024, // 500 MB
    val defaultCompression: CompressionType = CompressionType.GZIP,
    val maxConcurrentDownloads: Int = 3,
    val cleanupIntervalHours: Int = 24
)

data class OfflinePackInfo(
    val packId: String,
    val version: Long,
    val createdAt: Instant,
    val expiresAt: Instant,
    val regions: List<GeoRegion>,
    val timeRange: TimeRange,
    val metadata: PackMetadata,
    val filePath: String,
    val status: PackStatus,
    val lastAccessed: Instant
)

enum class PackStatus { READY, APPLIED, EXPIRED, CORRUPTED, DOWNLOADING }

data class DownloadProgress(
    val packId: String,
    val bytesDownloaded: Long,
    val totalBytes: Long,
    val status: DownloadStatus,
    val error: String?
)

enum class DownloadStatus { DOWNLOADING, COMPLETED, FAILED, PAUSED }

sealed interface PackError {
    data class PackNotFound(val packId: String) : PackError
    data class PackExpired(val packId: String) : PackError
    data class FileMissing(val packId: String) : PackError
    data class CorruptedPack(val reason: String) : PackError
    data class ChecksumMismatch(val expected: String, val actual: String) : PackError
    data class PackTooLarge(val actual: Long, val max: Long) : PackError
    data class DownloadFailed(val reason: String) : PackError
    data class ApplicationFailed(val reason: String) : PackError
    data class NotImplemented(val feature: String) : PackError
}