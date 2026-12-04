package org.aether.data.sync

import kotlinx.coroutines.flow.Flow
import kotlinx.datetime.Instant
import org.aether.model.*
import java.net.URI

/**
 * Aggregator client for communicating with the Aether aggregator server.
 * Handles authentication, request/response, streaming, and offline queuing.
 */
interface AggregatorClient {
    /**
     * Authenticate with the aggregator using device credentials.
     * Returns an auth token for subsequent requests.
     */
    suspend fun authenticate(deviceId: String, apiKey: String): AuthResult

    /**
     * Push observations to the aggregator.
     * Supports batching and compression.
     */
    suspend fun pushObservations(observations: List<Observation>, token: String): PushResult

    /**
     * Pull world state updates since a given version/cursor.
     * Returns delta updates for efficient sync.
     */
    suspend fun pullWorldState(sinceVersion: Long, token: String): WorldStateDelta

    /**
     * Stream real-time updates from aggregator via WebSocket/Server-Sent Events.
     */
    fun streamUpdates(token: String): Flow<WorldStateUpdate>

    /**
     * Register device capabilities and source subscriptions.
     */
    suspend fun registerDevice(device: DeviceRegistration, token: String): RegistrationResult

    /**
     * Download offline pack for a geographic region and time range.
     */
    suspend fun downloadOfflinePack(request: OfflinePackRequest, token: String): OfflinePack

    /**
     * Upload local changes (observations, annotations) when coming online.
     */
    suspend fun uploadLocalChanges(changes: List<LocalChange>, token: String): UploadResult

    /**
     * Check aggregator health and version compatibility.
     */
    suspend fun healthCheck(): AggregatorHealth
}

/**
 * Authentication result with token and metadata.
 */
data class AuthResult(
    val success: Boolean,
    val accessToken: String?,
    val refreshToken: String?,
    val expiresAt: Instant?,
    val deviceId: String?,
    val error: String?
)

/**
 * Result of pushing observations.
 */
data class PushResult(
    val accepted: Int,
    val rejected: Int,
    val errors: List<PushError>,
    val serverVersion: Long
)

data class PushError(
    val observationId: String,
    val code: String,
    val message: String
)

/**
 * World state delta for incremental sync.
 */
data class WorldStateDelta(
    val baseVersion: Long,
    val newVersion: Long,
    val addedEntities: List<Entity>,
    val updatedEntities: List<Entity>,
    val removedEntityIds: List<String>,
    val addedTracks: List<Track>,
    val updatedTracks: List<Track>,
    val removedTrackIds: List<String>,
    val addedEvents: List<Event>,
    val updatedEvents: List<Event>,
    val removedEventIds: List<String>,
    val addedZones: List<Zone>,
    val updatedZones: List<Zone>,
    val removedZoneIds: List<String>,
    val sourceHealthUpdates: List<SourceHealth>,
    val cursor: String
)

/**
 * Real-time world state update.
 */
sealed interface WorldStateUpdate {
    data class EntityAdded(val entity: Entity, val version: Long) : WorldStateUpdate
    data class EntityUpdated(val entity: Entity, val version: Long) : WorldStateUpdate
    data class EntityRemoved(val entityId: String, val version: Long) : WorldStateUpdate
    data class TrackAdded(val track: Track, val version: Long) : WorldStateUpdate
    data class TrackUpdated(val track: Track, val version: Long) : WorldStateUpdate
    data class TrackRemoved(val trackId: String, val version: Long) : WorldStateUpdate
    data class EventAdded(val event: Event, val version: Long) : WorldStateUpdate
    data class EventUpdated(val event: Event, val version: Long) : WorldStateUpdate
    data class EventRemoved(val eventId: String, val version: Long) : WorldStateUpdate
    data class ZoneAdded(val zone: Zone, val version: Long) : WorldStateUpdate
    data class ZoneUpdated(val zone: Zone, val version: Long) : WorldStateUpdate
    data class ZoneRemoved(val zoneId: String, val version: Long) : WorldStateUpdate
    data class SourceHealthChanged(val health: SourceHealth, val version: Long) : WorldStateUpdate
    data class Heartbeat(val version: Long, val timestamp: Instant) : WorldStateUpdate
}

/**
 * Device registration info.
 */
data class DeviceRegistration(
    val deviceId: String,
    val deviceType: String, // "mobile", "desktop", "embedded"
    val platform: String, // "android", "ios", "linux"
    val appVersion: String,
    val capabilities: List<String>, // "gps", "camera", "microphone", "sensors"
    val subscribedSources: List<String>,
    val subscribedRegions: List<GeoRegion>,
    val maxOfflinePackSize: Long, // bytes
    val preferredLanguage: String
)

data class GeoRegion(
    val regionId: String,
    val name: String,
    val h3Cells: List<Long>, // H3 cell indices at resolution 7
    val priority: Int // 1=highest
)

data class RegistrationResult(
    val success: Boolean,
    val deviceToken: String?,
    val assignedRegions: List<GeoRegion>,
    val syncInterval: Long, // milliseconds
    val error: String?
)

/**
 * Offline pack request and response.
 */
data class OfflinePackRequest(
    val packId: String,
    val regions: List<GeoRegion>,
    val timeRange: TimeRange,
    val includeEntities: Boolean,
    val includeTracks: Boolean,
    val includeEvents: Boolean,
    val includeZones: Boolean,
    val includeSourceRegistry: Boolean,
    val maxSizeBytes: Long,
    val compression: CompressionType
)

enum class CompressionType { NONE, GZIP, ZSTD, LZ4 }

data class OfflinePack(
    val packId: String,
    val version: Long,
    val createdAt: Instant,
    val expiresAt: Instant,
    val regions: List<GeoRegion>,
    val timeRange: TimeRange,
    val entities: List<Entity>,
    val tracks: List<Track>,
    val events: List<Event>,
    val zones: List<Zone>,
    val sourceRegistry: SourceRegistry?,
    val metadata: PackMetadata,
    val data: ByteArray // Compressed payload
)

data class PackMetadata(
    val entityCount: Int,
    val trackCount: Int,
    val eventCount: Int,
    val zoneCount: Int,
    val compressedSize: Long,
    val uncompressedSize: Long,
    val checksum: String // SHA-256
)

/**
 * Local changes to upload when online.
 */
sealed interface LocalChange {
    data class ObservationAdded(val observation: Observation) : LocalChange
    data class ObservationUpdated(val observation: Observation) : LocalChange
    data class ObservationRemoved(val observationId: String) : LocalChange
    data class AnnotationAdded(val annotation: Annotation) : LocalChange
    data class AnnotationUpdated(val annotation: Annotation) : LocalChange
    data class AnnotationRemoved(val annotationId: String) : LocalChange
    data class UserReportAdded(val report: UserReport) : LocalChange
}

data class Annotation(
    val annotationId: String,
    val entityId: String?,
    val trackId: String?,
    val eventId: String?,
    val zoneId: String?,
    val authorId: String,
    val text: String,
    val tags: List<String>,
    val createdAt: Instant,
    val updatedAt: Instant
)

data class UserReport(
    val reportId: String,
    val type: String, // "observation", "correction", "hazard", "info"
    val location: Wgs84Point,
    val description: String,
    val severity: Int, // 1-5
    val mediaUrls: List<String>,
    val authorId: String,
    val createdAt: Instant
)

data class UploadResult(
    val accepted: Int,
    val rejected: Int,
    val errors: List<UploadError>,
    val serverVersion: Long
)

data class UploadError(
    val changeId: String,
    val code: String,
    val message: String
)

/**
 * Aggregator health status.
 */
data class AggregatorHealth(
    val status: HealthStatus,
    val version: String,
    val uptimeSeconds: Long,
    val connectedDevices: Int,
    val observationsPerSecond: Double,
    val worldStateVersion: Long,
    val regions: List<RegionHealth>,
    val maintenanceWindow: MaintenanceWindow?
)

enum class HealthStatus { HEALTHY, DEGRADED, MAINTENANCE, DOWN }

data class RegionHealth(
    val regionId: String,
    val status: HealthStatus,
    val latencyMs: Double,
    val lastSync: Instant
)

data class MaintenanceWindow(
    val start: Instant,
    val end: Instant,
    val message: String
)

/**
 * Time range utility.
 */
data class TimeRange(
    val start: Instant,
    val end: Instant
)

/**
 * WGS84 point.
 */
data class Wgs84Point(
    val latitude: Double,
    val longitude: Double,
    val altitude: Double = 0.0
)