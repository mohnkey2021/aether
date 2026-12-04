package org.aether.data.sync

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant
import kotlinx.datetime.TimeZone
import kotlinx.datetime.utc
import org.aether.common.Result
import org.aether.common.geo.H3Index
import org.aether.common.geo.H3
import org.aether.model.*
import java.util.concurrent.Executors

/**
 * Orchestrates the sync process between local device and aggregator.
 * Handles scheduling, conflict resolution, offline queue, and retry logic.
 */
class SyncOrchestrator(
    private val aggregatorClient: AggregatorClient,
    private val deltaApplier: DeltaApplier,
    private val offlinePackManager: OfflinePackManager,
    private val entityStore: EntityStore,
    private val observationQueue: ObservationQueue,
    private val config: SyncOrchestratorConfig
) {

    private val scope = CoroutineScope(Executors.newSingleThreadExecutor().asCoroutineDispatcher() + Job())
    private val syncState = MutableStateFlow<SyncState>(SyncState.IDLE)
    private val lastSyncTime = MutableStateFlow<Instant?>(null)
    private val nextScheduledSync = MutableStateFlow<Instant?>(null)
    private var authToken: String? = null
    private var deviceRegistration: DeviceRegistration? = null

    val state: StateFlow<SyncState> = syncState
    val lastSync: StateFlow<Instant?> = lastSyncTime
    val nextSync: StateFlow<Instant?> = nextScheduledSync

    /**
     * Initialize and start sync orchestrator.
     */
    suspend fun start(deviceId: String, apiKey: String, registration: DeviceRegistration): Result<Unit, SyncError> {
        // Authenticate
        val authResult = aggregatorClient.authenticate(deviceId, apiKey)
        if (!authResult.success) {
            return Result.failure(SyncError.AuthenticationFailed(authResult.error ?: "Unknown"))
        }
        authToken = authResult.accessToken
        deviceRegistration = registration

        // Register device
        val regResult = aggregatorClient.registerDevice(registration, authToken!!)
        if (!regResult.success) {
            return Result.failure(SyncError.RegistrationFailed(regResult.error ?: "Unknown"))
        }

        // Schedule periodic sync
        schedulePeriodicSync(regResult.syncInterval)

        // Start sync loop
        scope.launch { syncLoop() }

        syncState.value = SyncState.READY
        return Result.success(Unit)
    }

    /**
     * Stop the sync orchestrator.
     */
    fun stop() {
        scope.cancel()
        syncState.value = SyncState.STOPPED
    }

    /**
     * Trigger an immediate sync.
     */
    suspend fun syncNow(): Result<SyncResult, SyncError> {
        authToken?.let { token ->
            return performSync(token)
        }
        return Result.failure(SyncError.NotAuthenticated)
    }

    /**
     * Queue observations for next sync.
     */
    suspend fun queueObservations(observations: List<Observation>) {
        observationQueue.enqueue(observations)
        // Trigger immediate sync if queue is large
        if (observationQueue.size > config.immediateSyncThreshold) {
            scope.launch { syncNow() }
        }
    }

    /**
     * Queue local changes for upload.
     */
    suspend fun queueLocalChanges(changes: List<LocalChange>) {
        // Store in local queue for next sync
        observationQueue.enqueueChanges(changes)
    }

    /**
     * Get current sync statistics.
     */
    fun getStats(): SyncStats {
        return SyncStats(
            state = syncState.value,
            lastSyncTime = lastSyncTime.value,
            nextScheduledSync = nextScheduledSync.value,
            queuedObservations = observationQueue.size,
            queuedChanges = observationQueue.changesSize,
            pendingDeltas = deltaApplier.getSyncStatus().pendingDeltaCount,
            currentVersion = deltaApplier.currentVersion.value,
            offlinePacks = offlinePackManager.listPacks().size
        )
    }

    private fun schedulePeriodicSync(intervalMs: Long) {
        val next = Clock.System.now().instant().plus(intervalMs, kotlinx.datetime.DateTimeUnit.MILLISECOND)
        nextScheduledSync.value = next
    }

    private suspend fun syncLoop() {
        while (scope.coroutineContext[Job]?.isActive == true) {
            val nextSync = nextScheduledSync.value
            if (nextSync != null) {
                val now = Clock.System.now().instant()
                val delayMs = (nextSync.epochMilliseconds - now.epochMilliseconds).coerceAtLeast(0)
                if (delayMs > 0) {
                    delay(delayMs)
                }
            }

            authToken?.let { token ->
                scope.launch { performSync(token) }
            }

            // Reschedule
            val interval = deviceRegistration?.let { config.syncIntervalMs } ?: config.defaultSyncIntervalMs
            schedulePeriodicSync(interval)
        }
    }

    private suspend fun performSync(token: String): Result<SyncResult, SyncError> {
        syncState.value = SyncState.SYNCING
        val startTime = Clock.System.now().instant()
        var pushed = 0
        var pulled = 0
        var errors = 0

        try {
            // 1. Push queued observations
            val observations = observationQueue.dequeue(config.batchSize)
            if (observations.isNotEmpty()) {
                val pushResult = aggregatorClient.pushObservations(observations, token)
                pushed = pushResult.accepted
                errors += pushResult.rejected
                // Re-queue rejected observations (with backoff)
                pushResult.errors.forEach { error ->
                    val obs = observations.find { it.observationId == error.observationId }
                    obs?.let { observationQueue.requeueWithBackoff(it) }
                }
            }

            // 2. Push local changes
            val changes = observationQueue.dequeueChanges(config.batchSize)
            if (changes.isNotEmpty()) {
                val uploadResult = aggregatorClient.uploadLocalChanges(changes, token)
                errors += uploadResult.rejected
            }

            // 3. Pull world state delta
            val currentVersion = deltaApplier.currentVersion.value
            val delta = aggregatorClient.pullWorldState(currentVersion, token)
            val applyResult = deltaApplier.applyDelta(delta)
            if (applyResult.isSuccess) {
                pulled = delta.addedEntities.size + delta.addedTracks.size + delta.addedEvents.size + delta.addedZones.size
            } else {
                errors++
                // Handle version gap - may need full resync
                if (applyResult.errorOrNull() is DeltaError.VersionGap) {
                    // Request offline pack or full sync
                    syncState.value = SyncState.VERSION_GAP
                    return Result.failure(SyncError.VersionGap(applyResult.errorOrNull()!!.toString()))
                }
            }

            // 4. Apply any real-time updates received during sync
            // (handled by stream listener)

            lastSyncTime.value = Clock.System.now().instant()
            syncState.value = SyncState.READY

            return Result.success(SyncResult(
                success = true,
                pushedObservations = pushed,
                pulledUpdates = pulled,
                errors = errors,
                durationMs = (Clock.System.now().instant().epochMilliseconds - startTime.epochMilliseconds),
                newVersion = deltaApplier.currentVersion.value
            ))

        } catch (e: Exception) {
            syncState.value = SyncState.ERROR(e.message ?: "Unknown error")
            return Result.failure(SyncError.SyncFailed(e.message ?: "Unknown error"))
        }
    }
}

data class SyncOrchestratorConfig(
    val batchSize: Int = 1000,
    val immediateSyncThreshold: Int = 5000,
    val syncIntervalMs: Long = 5 * 60 * 1000, // 5 minutes
    val defaultSyncIntervalMs: Long = 5 * 60 * 1000,
    val maxRetries: Int = 3,
    val retryBackoffBaseMs: Long = 1000
)

enum class SyncState {
    IDLE, READY, SYNCING, VERSION_GAP, OFFLINE, ERROR(String), STOPPED
}

data class SyncResult(
    val success: Boolean,
    val pushedObservations: Int,
    val pulledUpdates: Int,
    val errors: Int,
    val durationMs: Long,
    val newVersion: Long
)

data class SyncStats(
    val state: SyncState,
    val lastSyncTime: Instant?,
    val nextScheduledSync: Instant?,
    val queuedObservations: Int,
    val queuedChanges: Int,
    val pendingDeltas: Int,
    val currentVersion: Long,
    val offlinePacks: Int
)

sealed interface SyncError {
    data class AuthenticationFailed(val reason: String) : SyncError
    data class RegistrationFailed(val reason: String) : SyncError
    data class NotAuthenticated : SyncError
    data class VersionGap(val reason: String) : SyncError
    data class SyncFailed(val reason: String) : SyncError
    data class NetworkError(val reason: String) : SyncError
    data class StorageError(val reason: String) : SyncError
}

/**
 * Observation queue with persistence and backoff.
 */
class ObservationQueue(
    private val maxSize: Int = 100000
) {
    private val queue = java.util.concurrent.ConcurrentLinkedQueue<QueuedObservation>()
    private val changesQueue = java.util.concurrent.ConcurrentLinkedQueue<LocalChange>()
    private val backoffTracker = java.util.concurrent.ConcurrentHashMap<String, BackoffInfo>()

    val size: Int get() = queue.size
    val changesSize: Int get() = changesQueue.size

    fun enqueue(observations: List<Observation>) {
        observations.forEach { obs ->
            if (queue.size >= maxSize) {
                queue.poll() // Drop oldest
            }
            queue.offer(QueuedObservation(obs, 0, Clock.System.now().instant()))
        }
    }

    fun enqueueChanges(changes: List<LocalChange>) {
        changes.forEach { changesQueue.offer(it) }
    }

    fun dequeue(count: Int): List<Observation> {
        val result = mutableListOf<Observation>()
        repeat(count) {
            queue.poll()?.let { qobs ->
                if (qobs.backoffUntil > Clock.System.now().instant()) {
                    // Still in backoff, requeue
                    queue.offer(qobs)
                } else {
                    result.add(qobs.observation)
                }
            } ?: break
        }
        return result
    }

    fun dequeueChanges(count: Int): List<LocalChange> {
        val result = mutableListOf<LocalChange>()
        repeat(count) {
            changesQueue.poll()?.let { result.add(it) } ?: break
        }
        return result
    }

    fun requeueWithBackoff(observation: Observation) {
        val key = observation.observationId
        val backoffInfo = backoffTracker.getOrPut(key) { BackoffInfo(0, 0) }
        val attempt = backoffInfo.attempt + 1
        val delayMs = (1000 * Math.pow(2.0, attempt.toDouble())).toLong().coerceAtMost(300000) // Max 5 min
        val backoffUntil = Clock.System.now().instant().plus(delayMs, kotlinx.datetime.DateTimeUnit.MILLISECOND)
        backoffTracker[key] = BackoffInfo(attempt, backoffUntil.epochMilliseconds)
        queue.offer(QueuedObservation(observation, attempt, backoffUntil))
    }

    fun clearBackoff(observationId: String) {
        backoffTracker.remove(observationId)
    }
}

data class QueuedObservation(
    val observation: Observation,
    val attempt: Int,
    val backoffUntil: Instant
)

data class BackoffInfo(
    val attempt: Int,
    val backoffUntilMs: Long
)

// Store interfaces (minimal for sync)
interface EntityStore {
    fun getAllIds(): List<String>
}