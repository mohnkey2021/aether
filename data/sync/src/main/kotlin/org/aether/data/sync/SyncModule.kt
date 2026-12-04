package org.aether.data.sync

import android.content.Context
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import org.aether.common.Result
import org.aether.data.sources.SourceAdapterV2
import org.aether.model.*

/**
 * Main entry point for the data:sync module.
 * Provides configured instances of all sync components.
 */
class SyncModule(
    private val context: Context,
    private val config: SyncModuleConfig
) {

    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private val aggregatorClient: AggregatorClient
    private val deltaApplier: DeltaApplier
    private val offlinePackManager: OfflinePackManager
    private val syncOrchestrator: SyncOrchestrator
    private val observationQueue: ObservationQueue

    init {
        // Initialize stores (would use core:store implementations)
        val entityStore = createEntityStore()
        val trackStore = createTrackStore()
        val eventStore = createEventStore()
        val zoneStore = createZoneStore()
        val sourceHealthStore = createSourceHealthStore()

        // Initialize components
        observationQueue = ObservationQueue(config.maxQueueSize)

        aggregatorClient = OkHttpAggregatorClient(
            baseUrl = config.aggregatorBaseUrl,
            config = ClientConfig(
                connectTimeout = config.connectTimeout,
                readTimeout = config.readTimeout,
                writeTimeout = config.writeTimeout,
                batchSize = config.batchSize,
                deltaLimit = config.deltaLimit,
                maxIdleConnections = config.maxIdleConnections,
                keepAliveDuration = config.keepAliveDuration,
                wsPingInterval = config.wsPingInterval
            )
        )

        deltaApplier = DeltaApplier(
            entityStore = entityStore,
            trackStore = trackStore,
            eventStore = eventStore,
            zoneStore = zoneStore,
            sourceHealthStore = sourceHealthStore,
            config = DeltaApplierConfig(
                maxPendingDeltas = config.maxPendingDeltas,
                deltaLimit = config.deltaLimit,
                validationEnabled = config.validationEnabled
            )
        )

        val storageDir = File(context.filesDir, "offline_packs")
        offlinePackManager = OfflinePackManager(
            storageDir = storageDir,
            aggregatorClient = aggregatorClient,
            deltaApplier = deltaApplier,
            config = OfflinePackManagerConfig(
                maxPackSizeBytes = config.maxPackSizeBytes,
                defaultCompression = config.defaultCompression,
                maxConcurrentDownloads = config.maxConcurrentDownloads,
                cleanupIntervalHours = config.cleanupIntervalHours
            )
        )

        syncOrchestrator = SyncOrchestrator(
            aggregatorClient = aggregatorClient,
            deltaApplier = deltaApplier,
            offlinePackManager = offlinePackManager,
            entityStore = entityStore,
            observationQueue = observationQueue,
            config = SyncOrchestratorConfig(
                batchSize = config.batchSize,
                immediateSyncThreshold = config.immediateSyncThreshold,
                syncIntervalMs = config.syncIntervalMs,
                defaultSyncIntervalMs = config.defaultSyncIntervalMs,
                maxRetries = config.maxRetries,
                retryBackoffBaseMs = config.retryBackoffBaseMs
            )
        )
    }

    /**
     * Start the sync system.
     */
    suspend fun start(deviceId: String, apiKey: String, registration: DeviceRegistration): Result<Unit, SyncError> {
        return syncOrchestrator.start(deviceId, apiKey, registration)
    }

    /**
     * Stop the sync system.
     */
    fun stop() {
        syncOrchestrator.stop()
        scope.cancel()
    }

    /**
     * Get the aggregator client for direct API calls.
     */
    fun getAggregatorClient(): AggregatorClient = aggregatorClient

    /**
     * Get the delta applier for manual delta application.
     */
    fun getDeltaApplier(): DeltaApplier = deltaApplier

    /**
     * Get the offline pack manager.
     */
    fun getOfflinePackManager(): OfflinePackManager = offlinePackManager

    /**
     * Get the sync orchestrator for high-level sync control.
     */
    fun getSyncOrchestrator(): SyncOrchestrator = syncOrchestrator

    /**
     * Queue observations from source adapters.
     */
    suspend fun queueObservations(observations: List<Observation>) {
        syncOrchestrator.queueObservations(observations)
    }

    /**
     * Get current sync statistics.
     */
    fun getStats() = syncOrchestrator.getStats()

    // Factory methods for stores (would be replaced with actual core:store implementations)
    private fun createEntityStore(): EntityStore = object : EntityStore {
        private val entities = java.util.concurrent.ConcurrentHashMap<String, Entity>()
        override fun insert(entity: Entity) { entities[entity.entityId] = entity }
        override fun upsert(entity: Entity) { entities[entity.entityId] = entity }
        override fun delete(id: String) { entities.remove(id) }
        override fun clear() { entities.clear() }
        override fun getAllIds(): List<String> = entities.keys.toList()
    }

    private fun createTrackStore(): TrackStore = object : TrackStore {
        private val tracks = java.util.concurrent.ConcurrentHashMap<String, Track>()
        override fun insert(track: Track) { tracks[track.trackId] = track }
        override fun upsert(track: Track) { tracks[track.trackId] = track }
        override fun delete(id: String) { tracks.remove(id) }
        override fun clear() { tracks.clear() }
    }

    private fun createEventStore(): EventStore = object : EventStore {
        private val events = java.util.concurrent.ConcurrentHashMap<String, Event>()
        override fun insert(event: Event) { events[event.eventId] = event }
        override fun upsert(event: Event) { events[event.eventId] = event }
        override fun delete(id: String) { events.remove(id) }
        override fun clear() { events.clear() }
    }

    private fun createZoneStore(): ZoneStore = object : ZoneStore {
        private val zones = java.util.concurrent.ConcurrentHashMap<String, Zone>()
        override fun insert(zone: Zone) { zones[zone.zoneId] = zone }
        override fun upsert(zone: Zone) { zones[zone.zoneId] = zone }
        override fun delete(id: String) { zones.remove(id) }
        override fun clear() { zones.clear() }
    }

    private fun createSourceHealthStore(): SourceHealthStore = object : SourceHealthStore {
        private val health = java.util.concurrent.ConcurrentHashMap<String, SourceHealth>()
        override fun upsert(h: SourceHealth) { health[h.sourceId] = h }
        override fun clear() { health.clear() }
    }
}

data class SyncModuleConfig(
    val aggregatorBaseUrl: String = "https://aggregator.aether.example.com",
    val connectTimeout: java.time.Duration = java.time.Duration.ofSeconds(30),
    val readTimeout: java.time.Duration = java.time.Duration.ofSeconds(120),
    val writeTimeout: java.time.Duration = java.time.Duration.ofSeconds(60),
    val batchSize: Int = 1000,
    val deltaLimit: Int = 10000,
    val maxIdleConnections: Int = 10,
    val keepAliveDuration: java.time.Duration = java.time.Duration.ofMinutes(5),
    val wsPingInterval: java.time.Duration = java.time.Duration.ofSeconds(30),
    val maxQueueSize: Int = 100000,
    val immediateSyncThreshold: Int = 5000,
    val syncIntervalMs: Long = 5 * 60 * 1000,
    val defaultSyncIntervalMs: Long = 5 * 60 * 1000,
    val maxRetries: Int = 3,
    val retryBackoffBaseMs: Long = 1000,
    val maxPendingDeltas: Int = 100,
    val validationEnabled: Boolean = true,
    val maxPackSizeBytes: Long = 500 * 1024 * 1024,
    val defaultCompression: CompressionType = CompressionType.GZIP,
    val maxConcurrentDownloads: Int = 3,
    val cleanupIntervalHours: Int = 24
)