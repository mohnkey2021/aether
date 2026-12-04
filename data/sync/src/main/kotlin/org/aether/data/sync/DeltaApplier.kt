package org.aether.data.sync

import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.datetime.Instant
import org.aether.common.Result
import org.aether.common.geo.H3Index
import org.aether.model.*
import java.util.concurrent.ConcurrentHashMap

/**
 * Applies delta updates to local world state store.
 * Handles conflict resolution, validation, and consistency.
 */
class DeltaApplier(
    private val entityStore: EntityStore,
    private val trackStore: TrackStore,
    private val eventStore: EventStore,
    private val zoneStore: ZoneStore,
    private val sourceHealthStore: SourceHealthStore,
    private val config: DeltaApplierConfig
) {

    private val version = MutableStateFlow(0L)
    private val pendingDeltas = ConcurrentHashMap<Long, WorldStateDelta>()
    private val appliedVersions = ConcurrentHashMap<Long, Instant>()

    val currentVersion: StateFlow<Long> = version
    val lastAppliedAt: StateFlow<Instant?> = MutableStateFlow(null)

    /**
     * Apply a world state delta to local stores.
     * Returns the new version if successful.
     */
    suspend fun applyDelta(delta: WorldStateDelta): Result<Long, DeltaError> {
        // Validate delta integrity
        val validation = validateDelta(delta)
        if (validation.isFailure) {
            return Result.failure(validation.errorOrNull()!!)
        }

        // Check version continuity
        if (delta.baseVersion != version.value) {
            // Gap detected - queue for later or request full sync
            pendingDeltas[delta.newVersion] = delta
            return Result.failure(DeltaError.VersionGap(
                expected = version.value,
                received = delta.baseVersion,
                deltaVersion = delta.newVersion
            ))
        }

        // Apply changes in order: removes -> updates -> adds
        // This ensures referential integrity

        // 1. Remove entities
        delta.removedEntityIds.forEach { id ->
            entityStore.delete(id)
        }

        // 2. Remove tracks
        delta.removedTrackIds.forEach { id ->
            trackStore.delete(id)
        }

        // 3. Remove events
        delta.removedEventIds.forEach { id ->
            eventStore.delete(id)
        }

        // 4. Remove zones
        delta.removedZoneIds.forEach { id ->
            zoneStore.delete(id)
        }

        // 5. Update entities (before adding new ones that might reference them)
        delta.updatedEntities.forEach { entity ->
            entityStore.upsert(entity)
        }

        // 6. Update tracks
        delta.updatedTracks.forEach { track ->
            trackStore.upsert(track)
        }

        // 7. Update events
        delta.updatedEvents.forEach { event ->
            eventStore.upsert(event)
        }

        // 8. Update zones
        delta.updatedZones.forEach { zone ->
            zoneStore.upsert(zone)
        }

        // 9. Add new entities
        delta.addedEntities.forEach { entity ->
            entityStore.insert(entity)
        }

        // 10. Add new tracks
        delta.addedTracks.forEach { track ->
            trackStore.insert(track)
        }

        // 11. Add new events
        delta.addedEvents.forEach { event ->
            eventStore.insert(event)
        }

        // 12. Add new zones
        delta.addedZones.forEach { zone ->
            zoneStore.insert(zone)
        }

        // 13. Update source health
        delta.sourceHealthUpdates.forEach { health ->
            sourceHealthStore.upsert(health)
        }

        // Update version
        version.value = delta.newVersion
        lastAppliedAt.value = Instant.now()
        appliedVersions[delta.newVersion] = Instant.now()

        // Try to apply any queued deltas
        applyPendingDeltas()

        return Result.success(delta.newVersion)
    }

    /**
     * Apply a real-time update.
     */
    suspend fun applyUpdate(update: WorldStateUpdate): Result<Unit, DeltaError> {
        return when (update) {
            is WorldStateUpdate.EntityAdded -> {
                entityStore.insert(update.entity)
                version.value = update.version
                Result.success(Unit)
            }
            is WorldStateUpdate.EntityUpdated -> {
                entityStore.upsert(update.entity)
                version.value = update.version
                Result.success(Unit)
            }
            is WorldStateUpdate.EntityRemoved -> {
                entityStore.delete(update.entityId)
                version.value = update.version
                Result.success(Unit)
            }
            is WorldStateUpdate.TrackAdded -> {
                trackStore.insert(update.track)
                version.value = update.version
                Result.success(Unit)
            }
            is WorldStateUpdate.TrackUpdated -> {
                trackStore.upsert(update.track)
                version.value = update.version
                Result.success(Unit)
            }
            is WorldStateUpdate.TrackRemoved -> {
                trackStore.delete(update.trackId)
                version.value = update.version
                Result.success(Unit)
            }
            is WorldStateUpdate.EventAdded -> {
                eventStore.insert(update.event)
                version.value = update.version
                Result.success(Unit)
            }
            is WorldStateUpdate.EventUpdated -> {
                eventStore.upsert(update.event)
                version.value = update.version
                Result.success(Unit)
            }
            is WorldStateUpdate.EventRemoved -> {
                eventStore.delete(update.eventId)
                version.value = update.version
                Result.success(Unit)
            }
            is WorldStateUpdate.ZoneAdded -> {
                zoneStore.insert(update.zone)
                version.value = update.version
                Result.success(Unit)
            }
            is WorldStateUpdate.ZoneUpdated -> {
                zoneStore.upsert(update.zone)
                version.value = update.version
                Result.success(Unit)
            }
            is WorldStateUpdate.ZoneRemoved -> {
                zoneStore.delete(update.zoneId)
                version.value = update.version
                Result.success(Unit)
            }
            is WorldStateUpdate.SourceHealthChanged -> {
                sourceHealthStore.upsert(update.health)
                version.value = update.version
                Result.success(Unit)
            }
            is WorldStateUpdate.Heartbeat -> {
                version.value = update.version
                Result.success(Unit)
            }
        }
    }

    /**
     * Load and apply an offline pack.
     */
    suspend fun applyOfflinePack(pack: OfflinePack): Result<Long, DeltaError> {
        // Validate pack integrity
        val checksum = calculateChecksum(pack.data)
        if (checksum != pack.metadata.checksum) {
            return Result.failure(DeltaError.ChecksumMismatch(
                expected = pack.metadata.checksum,
                actual = checksum
            ))
        }

        // Decompress if needed
        val data = decompress(pack.data, pack.metadata.compression ?: CompressionType.NONE)

        // Deserialize world state
        val worldState = deserializeWorldState(data)

        // Apply as base version (replace local state)
        entityStore.clear()
        trackStore.clear()
        eventStore.clear()
        zoneStore.clear()
        sourceHealthStore.clear()

        worldState.entities.forEach { entityStore.insert(it) }
        worldState.tracks.forEach { trackStore.insert(it) }
        worldState.events.forEach { eventStore.insert(it) }
        worldState.zones.forEach { zoneStore.insert(it) }
        worldState.sourceHealth.forEach { sourceHealthStore.upsert(it) }

        version.value = pack.version
        lastAppliedAt.value = Instant.now()

        return Result.success(pack.version)
    }

    /**
     * Get current sync status.
     */
    fun getSyncStatus(): SyncStatus {
        return SyncStatus(
            currentVersion = version.value,
            lastAppliedAt = lastAppliedAt.value,
            pendingDeltaCount = pendingDeltas.size,
            oldestPendingVersion = pendingDeltas.keys.minOrNull(),
            isHealthy = pendingDeltas.size < config.maxPendingDeltas
        )
    }

    /**
     * Force resync from a specific version.
     */
    suspend fun forceResync(fromVersion: Long): Result<Unit, DeltaError> {
        version.value = fromVersion
        pendingDeltas.clear()
        appliedVersions.clear()
        lastAppliedAt.value = null
        return Result.success(Unit)
    }

    private fun validateDelta(delta: WorldStateDelta): Result<Unit, DeltaError> {
        // Check version ordering
        if (delta.newVersion <= delta.baseVersion) {
            return Result.failure(DeltaError.InvalidVersionOrder(
                base = delta.baseVersion,
                new = delta.newVersion
            ))
        }

        // Validate entity references in tracks
        val entityIds = entityStore.getAllIds().toSet()
        delta.addedTracks.forEach { track ->
            if (!entityIds.contains(track.entityId)) {
                return Result.failure(DeltaError.MissingEntityReference(
                    trackId = track.trackId,
                    entityId = track.entityId
                ))
            }
        }
        delta.updatedTracks.forEach { track ->
            if (!entityIds.contains(track.entityId)) {
                return Result.failure(DeltaError.MissingEntityReference(
                    trackId = track.trackId,
                    entityId = track.entityId
                ))
            }
        }

        // Validate zone geometries
        (delta.addedZones + delta.updatedZones).forEach { zone ->
            if (zone.geometry.isEmpty()) {
                return Result.failure(DeltaError.InvalidGeometry(
                    zoneId = zone.zoneId,
                    reason = "Empty geometry"
                ))
            }
        }

        // Check for duplicate IDs within delta
        val allEntityIds = (delta.addedEntities + delta.updatedEntities).map { it.entityId }
        if (allEntityIds.distinct().size != allEntityIds.size) {
            return Result.failure(DeltaError.DuplicateIds("Duplicate entity IDs in delta"))
        }

        return Result.success(Unit)
    }

    private fun applyPendingDeltas() {
        var current = version.value
        while (true) {
            val next = pendingDeltas.remove(current + 1)
            if (next == null) break
            // Apply without validation (already validated when queued)
            applyDeltaUnchecked(next)
            current = next.newVersion
        }
    }

    private fun applyDeltaUnchecked(delta: WorldStateDelta) {
        delta.removedEntityIds.forEach { entityStore.delete(it) }
        delta.removedTrackIds.forEach { trackStore.delete(it) }
        delta.removedEventIds.forEach { eventStore.delete(it) }
        delta.removedZoneIds.forEach { zoneStore.delete(it) }

        delta.updatedEntities.forEach { entityStore.upsert(it) }
        delta.updatedTracks.forEach { trackStore.upsert(it) }
        delta.updatedEvents.forEach { eventStore.upsert(it) }
        delta.updatedZones.forEach { zoneStore.upsert(it) }

        delta.addedEntities.forEach { entityStore.insert(it) }
        delta.addedTracks.forEach { trackStore.insert(it) }
        delta.addedEvents.forEach { eventStore.insert(it) }
        delta.addedZones.forEach { zoneStore.insert(it) }

        delta.sourceHealthUpdates.forEach { sourceHealthStore.upsert(it) }

        version.value = delta.newVersion
        lastAppliedAt.value = Instant.now()
        appliedVersions[delta.newVersion] = Instant.now()
    }

    private fun calculateChecksum(data: ByteArray): String {
        return java.security.MessageDigest.getInstance("SHA-256")
            .digest(data)
            .joinToString("") { "%02x".format(it) }
    }

    private fun decompress(data: ByteArray, type: CompressionType): ByteArray {
        return when (type) {
            CompressionType.NONE -> data
            CompressionType.GZIP -> {
                java.util.zip.GZIPInputStream(java.io.ByteArrayInputStream(data)).readAllBytes()
            }
            CompressionType.ZSTD -> {
                // Would need ZSTD library
                throw UnsupportedOperationException("ZSTD not implemented")
            }
            CompressionType.LZ4 -> {
                // Would need LZ4 library
                throw UnsupportedOperationException("LZ4 not implemented")
            }
        }
    }

    private fun deserializeWorldState(data: ByteArray): WorldStateSnapshot {
        // Would use protobuf or JSON deserialization
        throw UnsupportedOperationException("Deserialization not implemented")
    }
}

data class DeltaApplierConfig(
    val maxPendingDeltas: Int = 100,
    val deltaLimit: Int = 10000,
    val validationEnabled: Boolean = true
)

data class SyncStatus(
    val currentVersion: Long,
    val lastAppliedAt: Instant?,
    val pendingDeltaCount: Int,
    val oldestPendingVersion: Long?,
    val isHealthy: Boolean
)

data class WorldStateSnapshot(
    val entities: List<Entity>,
    val tracks: List<Track>,
    val events: List<Event>,
    val zones: List<Zone>,
    val sourceHealth: List<SourceHealth>
)

sealed interface DeltaError {
    data class VersionGap(val expected: Long, val received: Long, val deltaVersion: Long) : DeltaError
    data class InvalidVersionOrder(val base: Long, val new: Long) : DeltaError
    data class MissingEntityReference(val trackId: String, val entityId: String) : DeltaError
    data class InvalidGeometry(val zoneId: String, val reason: String) : DeltaError
    data class DuplicateIds(val message: String) : DeltaError
    data class ChecksumMismatch(val expected: String, val actual: String) : DeltaError
    data class DeserializationFailed(val cause: String) : DeltaError
    data class StoreError(val operation: String, val cause: String) : DeltaError
}

// Store interfaces (to be implemented by core:store)
interface EntityStore {
    fun insert(entity: Entity)
    fun upsert(entity: Entity)
    fun delete(id: String)
    fun clear()
    fun getAllIds(): List<String>
}

interface TrackStore {
    fun insert(track: Track)
    fun upsert(track: Track)
    fun delete(id: String)
    fun clear()
}

interface EventStore {
    fun insert(event: Event)
    fun upsert(event: Event)
    fun delete(id: String)
    fun clear()
}

interface ZoneStore {
    fun insert(zone: Zone)
    fun upsert(zone: Zone)
    fun delete(id: String)
    fun clear()
}

interface SourceHealthStore {
    fun upsert(health: SourceHealth)
    fun clear()
}