package org.aether.engine.fusion

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.datetime.Instant
import kotlinx.serialization.Serializable
import org.aether.common.geo.H3Index
import org.aether.common.geo.Wgs84Point
import org.aether.common.result.Result
import org.aether.model.*
import org.apache.commons.math3.filter.DefaultProcessModel
import org.apache.commons.math3.filter.DefaultMeasurementModel
import org.apache.commons.math3.filter.KalmanFilter
import org.apache.commons.math3.linear.MatrixUtils
import org.apache.commons.math3.linear.RealMatrix
import org.apache.commons.math3.linear.RealVector
import org.apache.commons.math3.linear.ArrayRealVector
import org.apache.commons.math3.linear.Array2DRowRealMatrix
import java.util.concurrent.ConcurrentHashMap

/**
 * Fusion Engine per §5.1, §7.2, §23
 * - Kalman filtering for track state estimation
 * - Multi-hypothesis tracking (MHT) for ambiguous associations
 * - Entity resolution: merge observations into persistent entities
 * - Cross-source fusion: ADS-B + AIS + Radar + Camera + Satellite
 */

// ============================================================================
// Kalman Filter for Position/Velocity Estimation
// ============================================================================

/**
 * Constant velocity Kalman filter (6-state: x, y, z, vx, vy, vz)
 * Per §7.2: "dead-reckon aircraft by last known velocity vector (1-10s)"
 */
class KinematicKalmanFilter(
    private val processNoise: Double = 1.0,   // m^2/s^3
    private val measurementNoise: Double = 100.0, // m^2
    private val dt: Double = 1.0              // Time step seconds
) {
    // State: [x, y, z, vx, vy, vz]
    // State transition matrix (constant velocity)
    private val F = Array2DRowRealMatrix(arrayOf(
        doubleArrayOf(1.0, 0.0, 0.0, dt, 0.0, 0.0),
        doubleArrayOf(0.0, 1.0, 0.0, 0.0, dt, 0.0),
        doubleArrayOf(0.0, 0.0, 1.0, 0.0, 0.0, dt),
        doubleArrayOf(0.0, 0.0, 0.0, 1.0, 0.0, 0.0),
        doubleArrayOf(0.0, 0.0, 0.0, 0.0, 1.0, 0.0),
        doubleArrayOf(0.0, 0.0, 0.0, 0.0, 0.0, 1.0)
    ))

    // Measurement matrix (position only)
    private val H = Array2DRowRealMatrix(arrayOf(
        doubleArrayOf(1.0, 0.0, 0.0, 0.0, 0.0, 0.0),
        doubleArrayOf(0.0, 1.0, 0.0, 0.0, 0.0, 0.0),
        doubleArrayOf(0.0, 0.0, 1.0, 0.0, 0.0, 0.0)
    ))

    // Process noise covariance
    private val Q = Array2DRowRealMatrix(arrayOf(
        doubleArrayOf(processNoise * dt^3/3, 0.0, 0.0, processNoise * dt^2/2, 0.0, 0.0),
        doubleArrayOf(0.0, processNoise * dt^3/3, 0.0, 0.0, processNoise * dt^2/2, 0.0),
        doubleArrayOf(0.0, 0.0, processNoise * dt^3/3, 0.0, 0.0, processNoise * dt^2/2),
        doubleArrayOf(processNoise * dt^2/2, 0.0, 0.0, processNoise * dt, 0.0, 0.0),
        doubleArrayOf(0.0, processNoise * dt^2/2, 0.0, 0.0, processNoise * dt, 0.0),
        doubleArrayOf(0.0, 0.0, processNoise * dt^2/2, 0.0, 0.0, processNoise * dt)
    ))

    // Measurement noise covariance
    private val R = Array2DRowRealMatrix(arrayOf(
        doubleArrayOf(measurementNoise, 0.0, 0.0),
        doubleArrayOf(0.0, measurementNoise, 0.0),
        doubleArrayOf(0.0, 0.0, measurementNoise)
    ))

    private val filter = KalmanFilter(F, H, Q, R)
    private var initialized = false

    fun initialize(initialPosition: Wgs84Point, initialVelocity: Wgs84Point? = null, initialCovariance: RealMatrix? = null) {
        val state = ArrayRealVector(doubleArrayOf(
            initialPosition.latitude,
            initialPosition.longitude,
            initialPosition.height,
            initialVelocity?.latitude ?: 0.0,
            initialVelocity?.longitude ?: 0.0,
            initialVelocity?.height ?: 0.0
        ))
        filter.setState(state)
        filter.setStateCovariance(initialCovariance ?: MatrixUtils.createRealIdentityMatrix(6).scalarMultiply(1000.0))
        initialized = true
    }

    fun predict(): KinematicState? {
        if (!initialized) return null
        filter.predict()
        return extractState()
    }

    fun update(measurement: Wgs84Point, measurementCovariance: RealMatrix? = null): KinematicState? {
        if (!initialized) {
            initialize(measurement)
            return extractState()
        }
        
        val z = ArrayRealVector(doubleArrayOf(measurement.latitude, measurement.longitude, measurement.height))
        filter.correct(z)
        return extractState()
    }

    fun getState(): KinematicState? = if (initialized) extractState() else null

    private fun extractState(): KinematicState {
        val x = filter.getStateEstimation()
        val P = filter.getErrorCovariance()
        return KinematicState(
            position = Wgs84Point(x.getEntry(0), x.getEntry(1), x.getEntry(2)),
            velocity = Wgs84Point(x.getEntry(3), x.getEntry(4), x.getEntry(5)),
            covariance = P.copy()
        )
    }

    @Serializable
    data class KinematicState(
        val position: Wgs84Point,
        val velocity: Wgs84Point,
        val covariance: RealMatrix
    ) {
        fun uncertaintyRadius(): Double = kotlin.math.sqrt(covariance.getEntry(0, 0) + covariance.getEntry(1, 1) + covariance.getEntry(2, 2))
    }
}

// ============================================================================
// Multi-Hypothesis Tracking (MHT)
// ============================================================================

/**
 * MHT for ambiguous data association
 * Maintains multiple association hypotheses with probabilities
 */
class MultiHypothesisTracker(
    private val maxHypotheses: Int = 10,
    private val hypothesisThreshold: Double = 0.01,
    private val mergeThreshold: Double = 0.9
) {
    data class Hypothesis(
        val id: String,
        val trackId: Long,
        val observationId: String,
        val probability: Double,
        val state: KinematicKalmanFilter.KinematicState,
        val age: Int
    )

    private val hypotheses = mutableMapOf<Long, MutableList<Hypothesis>>()
    private var nextHypothesisId = 0L

    fun update(trackId: Long, observations: List<Observation>, filter: KinematicKalmanFilter): List<Hypothesis> {
        val currentHyps = hypotheses[trackId] ?: mutableListOf()
        val newHyps = mutableListOf<Hypothesis>()
        
        // Generate new hypotheses for each observation
        observations.forEach { obs ->
            val measurement = obs.geometry ?: return@forEach
            val predicted = filter.predict() ?: return@forEach
            
            // Compute likelihood
            val innovation = computeInnovation(predicted.position, measurement)
            val likelihood = computeLikelihood(innovation, predicted.covariance, obs.uncertainty)
            
            // Create hypothesis for each existing hypothesis (branch)
            if (currentHyps.isEmpty()) {
                val hyp = Hypothesis(
                    id = "hyp_${nextHypothesisId++}",
                    trackId = trackId,
                    observationId = obs.observationId,
                    probability = likelihood,
                    state = filter.getState()!!,
                    age = 1
                )
                newHyps.add(hyp)
            } else {
                currentHyps.forEach { parent ->
                    val childProb = parent.probability * likelihood
                    if (childProb > hypothesisThreshold) {
                        val hyp = Hypothesis(
                            id = "hyp_${nextHypothesisId++}",
                            trackId = trackId,
                            observationId = obs.observationId,
                            probability = childProb,
                            state = filter.getState()!!,
                            age = parent.age + 1
                        )
                        newHyps.add(hyp)
                    }
                }
            }
        }
        
        // Prune and merge
        val pruned = pruneHypotheses(newHyps)
        val merged = mergeSimilarHypotheses(pruned)
        
        hypotheses[trackId] = merged
        return merged
    }

    fun getBestHypothesis(trackId: Long): Hypothesis? {
        return hypotheses[trackId]?.maxByOrNull { it.probability }
    }

    private fun computeInnovation(predicted: Wgs84Point, measurement: Wgs84Point): RealVector {
        return ArrayRealVector(doubleArrayOf(
            measurement.latitude - predicted.latitude,
            measurement.longitude - predicted.longitude,
            measurement.height - predicted.height
        ))
    }

    private fun computeLikelihood(innovation: RealVector, predictedCov: RealMatrix, measurementUncertainty: Uncertainty): Double {
        val R = when (measurementUncertainty) {
            is Uncertainty.Radius -> MatrixUtils.createRealIdentityMatrix(3).scalarMultiply(measurementUncertainty.meters * measurementUncertainty.meters)
            is Uncertainty.Covariance -> Array2DRowRealMatrix(measurementUncertainty.matrix.chunked(measurementUncertainty.dimension))
        }
        val S = predictedCov.add(R)
        // Gaussian likelihood (simplified)
        val det = S.determinant()
        if (det <= 0) return 0.0
        val invS = S.inverse()
        val mahalanobis = innovation.dotProduct(invS.operate(innovation))
        return kotlin.math.exp(-0.5 * mahalanobis) / kotlin.math.sqrt((2 * kotlin.math.PI) * det)
    }

    private fun pruneHypotheses(hyps: List<Hypothesis>): List<Hypothesis> {
        return hyps
            .filter { it.probability > hypothesisThreshold }
            .sortedByDescending { it.probability }
            .take(maxHypotheses)
    }

    private fun mergeSimilarHypotheses(hyps: List<Hypothesis>): List<Hypothesis> {
        // Merge hypotheses with same observation and similar state
        val merged = mutableListOf<Hypothesis>()
        hyps.forEach { hyp ->
            val existing = merged.find { it.observationId == hyp.observationId && 
                distance(it.state.position, hyp.state.position) < 0.001 } // ~100m
            if (existing != null) {
                // Merge probabilities
                val idx = merged.indexOf(existing)
                merged[idx] = existing.copy(probability = existing.probability + hyp.probability)
            } else {
                merged.add(hyp)
            }
        }
        return merged
    }

    private fun distance(a: Wgs84Point, b: Wgs84Point): Double {
        val dLat = a.latitude - b.latitude
        val dLon = a.longitude - b.longitude
        val dH = a.height - b.height
        return kotlin.math.sqrt(dLat * dLat + dLon * dLon + dH * dH)
    }
}

// ============================================================================
// Entity Resolution
// ============================================================================

/**
 * Resolves observations into persistent entities
 * Handles: same entity seen by multiple sources, track-to-track association
 */
class EntityResolver(
    private val scope: CoroutineScope
) {
    private val entityStore = ConcurrentHashMap<String, ResolvedEntity>()
    private val associationThreshold = 0.01 // ~1km for same entity
    private val mergeThreshold = 0.9

    data class ResolvedEntity(
        val entityId: String,
        val kind: EntityKind,
        val primaryKey: EntityKey,
        val alternateKeys: MutableList<EntityKey> = mutableListOf(),
        val sourceTracks: MutableMap<String, TrackState> = mutableMapOf(), // sourceId -> track
        val fusedState: KinematicKalmanFilter.KinematicState?,
        val confidence: Double,
        val lastUpdated: Instant,
        val sourceCount: Int
    )

    data class TrackState(
        val trackId: String,
        val sourceId: String,
        val lastObservation: Observation,
        val filter: KinematicKalmanFilter,
        val hypothesisCount: Int
    )

    fun processObservations(observations: List<Observation>): List<EntityUpdate> {
        val updates = mutableListOf<EntityUpdate>()
        
        observations.forEach { obs ->
            val entityId = resolveEntityId(obs)
            val entity = entityStore.getOrPut(entityId) {
                createNewEntity(obs)
            }
            
            val update = associateObservation(entity, obs)
            updates.add(update)
        }
        
        // Cross-source association
        crossSourceAssociation().forEach { (entityId1, entityId2) ->
            mergeEntities(entityId1, entityId2).let { update ->
                if (update != null) updates.add(update)
            }
        }
        
        return updates
    }

    private fun resolveEntityId(obs: Observation): String {
        // Use primary keys if available
        return when {
            obs.providerRecordId != null && obs.sourceId.startsWith("adsb") -> "aircraft_${obs.providerRecordId}"
            obs.providerRecordId != null && obs.sourceId.startsWith("ais") -> "vessel_${obs.providerRecordId}"
            obs.providerRecordId != null && obs.sourceId.startsWith("celestrak") -> "satellite_${obs.providerRecordId}"
            else -> "track_${obs.observationId}"
        }
    }

    private fun createNewEntity(obs: Observation): ResolvedEntity {
        val kind = when {
            obs.sourceId.startsWith("adsb") -> EntityKind.AIRCRAFT
            obs.sourceId.startsWith("ais") -> EntityKind.VESSEL
            obs.sourceId.startsWith("celestrak") -> EntityKind.SATELLITE
            obs.sourceId.startsWith("user-camera") -> EntityKind.CAMERA_TRACK
            else -> EntityKind.ZONE_FEATURE
        }
        
        val key = when (kind) {
            EntityKind.AIRCRAFT -> EntityKey(icao24 = obs.providerRecordId)
            EntityKind.VESSEL -> EntityKey(mmsi = obs.providerRecordId)
            EntityKind.SATELLITE -> EntityKey(noradId = obs.providerRecordId?.toLongOrNull() ?: 0)
            EntityKind.CAMERA_TRACK -> EntityKey(localTrackId = obs.observationId)
            else -> EntityKey(zoneId = obs.observationId)
        }
        
        val filter = KinematicKalmanFilter()
        obs.geometry?.let { filter.initialize(it) }
        
        return ResolvedEntity(
            entityId = java.util.UUID.randomUUID().toString(),
            kind = kind,
            primaryKey = key,
            fusedState = filter.getState(),
            confidence = obs.confidence / 100.0,
            lastUpdated = Instant.now(),
            sourceCount = 1
        )
    }

    private fun associateObservation(entity: ResolvedEntity, obs: Observation): EntityUpdate {
        // Update or create track for this source
        val trackState = entity.sourceTracks.getOrPut(obs.sourceId) {
            val filter = KinematicKalmanFilter()
            obs.geometry?.let { filter.initialize(it) }
            TrackState(
                trackId = java.util.UUID.randomUUID().toString(),
                sourceId = obs.sourceId,
                lastObservation = obs,
                filter = filter,
                hypothesisCount = 0
            )
        }
        
        // Update track filter
        obs.geometry?.let { pos ->
            trackState.filter.update(pos)
            trackState.lastObservation = obs
        }
        
        // Fuse all source tracks into entity state
        val fusedState = fuseTracks(entity)
        entity.fusedState = fusedState
        entity.confidence = computeFusedConfidence(entity)
        entity.lastUpdated = Instant.now()
        entity.sourceCount = entity.sourceTracks.size
        
        return EntityUpdate(
            entityId = entity.entityId,
            kind = entity.kind,
            fusedState = fusedState,
            confidence = entity.confidence,
            sources = entity.sourceTracks.keys.toList(),
            isNew = false
        )
    }

    private fun fuseTracks(entity: ResolvedEntity): KinematicKalmanFilter.KinematicState? {
        // Weighted fusion by source confidence
        val tracks = entity.sourceTracks.values.toList()
        if (tracks.isEmpty()) return null
        if (tracks.size == 1) return tracks[0].filter.getState()
        
        // Covariance intersection fusion (simplified)
        var fusedPos = Wgs84Point(0.0, 0.0, 0.0)
        var fusedVel = Wgs84Point(0.0, 0.0, 0.0)
        var totalWeight = 0.0
        
        tracks.forEach { track ->
            val state = track.filter.getState() ?: return@forEach
            val weight = track.lastObservation.confidence / 100.0
            fusedPos = fusedPos.copy(
                latitude = fusedPos.latitude + state.position.latitude * weight,
                longitude = fusedPos.longitude + state.position.longitude * weight,
                height = fusedPos.height + state.position.height * weight
            )
            fusedVel = fusedVel.copy(
                latitude = fusedVel.latitude + state.velocity.latitude * weight,
                longitude = fusedVel.longitude + state.velocity.longitude * weight,
                height = fusedVel.height + state.velocity.height * weight
            )
            totalWeight += weight
        }
        
        fusedPos = fusedPos.copy(
            latitude = fusedPos.latitude / totalWeight,
            longitude = fusedPos.longitude / totalWeight,
            height = fusedPos.height / totalWeight
        )
        fusedVel = fusedVel.copy(
            latitude = fusedVel.latitude / totalWeight,
            longitude = fusedVel.longitude / totalWeight,
            height = fusedVel.height / totalWeight
        )
        
        // Create fused covariance (simplified)
        val fusedCov = MatrixUtils.createRealIdentityMatrix(6).scalarMultiply(1.0 / totalWeight)
        
        return KinematicKalmanFilter.KinematicState(fusedPos, fusedVel, fusedCov)
    }

    private fun computeFusedConfidence(entity: ResolvedEntity): Double {
        val tracks = entity.sourceTracks.values
        if (tracks.isEmpty()) return 0.0
        val avgConf = tracks.map { it.lastObservation.confidence }.average() / 100.0
        val sourceBonus = kotlin.math.min(entity.sourceCount * 0.1, 0.3)
        return kotlin.math.min(1.0, avgConf + sourceBonus)
    }

    private fun crossSourceAssociation(): List<Pair<String, String>> {
        val associations = mutableListOf<Pair<String, String>>()
        val entities = entityStore.values.toList()
        
        for (i in entities.indices) {
            for (j in i+1 until entities.size) {
                val e1 = entities[i]
                val e2 = entities[j]
                
                // Check if same physical entity (different sources)
                if (shouldMerge(e1, e2)) {
                    associations.add(e1.entityId to e2.entityId)
                }
            }
        }
        return associations
    }

    private fun shouldMerge(e1: ResolvedEntity, e2: ResolvedEntity): Boolean {
        // Must be same kind
        if (e1.kind != e2.kind) return false
        
        // Must have different primary sources
        val sources1 = e1.sourceTracks.keys.toSet()
        val sources2 = e2.sourceTracks.keys.toSet()
        if (sources1.intersect(sources2).isNotEmpty()) return false
        
        // Spatial proximity
        val state1 = e1.fusedState
        val state2 = e2.fusedState
        if (state1 == null || state2 == null) return false
        
        val dist = distance(state1.position, state2.position)
        return dist < associationThreshold
    }

    private fun distance(a: Wgs84Point, b: Wgs84Point): Double {
        val dLat = a.latitude - b.latitude
        val dLon = a.longitude - b.longitude
        val dH = a.height - b.height
        return kotlin.math.sqrt(dLat * dLat + dLon * dLon + dH * dH)
    }

    private fun mergeEntities(id1: String, id2: String): EntityUpdate? {
        val e1 = entityStore[id1]
        val e2 = entityStore[id2]
        if (e1 == null || e2 == null) return null
        
        // Merge e2 into e1
        e2.sourceTracks.forEach { (sourceId, track) ->
            e1.sourceTracks[sourceId] = track
        }
        e1.alternateKeys.addAll(e2.alternateKeys)
        e1.fusedState = fuseTracks(e1)
        e1.confidence = computeFusedConfidence(e1)
        e1.lastUpdated = Instant.now()
        e1.sourceCount = e1.sourceTracks.size
        
        entityStore.remove(id2)
        
        return EntityUpdate(
            entityId = e1.entityId,
            kind = e1.kind,
            fusedState = e1.fusedState,
            confidence = e1.confidence,
            sources = e1.sourceTracks.keys.toList(),
            isNew = false
        )
    }

    @Serializable
    data class EntityUpdate(
        val entityId: String,
        val kind: EntityKind,
        val fusedState: KinematicKalmanFilter.KinematicState?,
        val confidence: Double,
        val sources: List<String>,
        val isNew: Boolean
    )
}

// ============================================================================
// Main Fusion Engine
// ============================================================================

class FusionEngine(
    private val scope: CoroutineScope
) {
    private val kalmanFilters = ConcurrentHashMap<String, KinematicKalmanFilter>()
    private val mht = MultiHypothesisTracker()
    private val entityResolver = EntityResolver(scope)

    fun processObservations(observations: List<Observation>): FusionResult {
        // Group by entity candidate
        val byEntity = observations.groupBy { resolveEntityCandidate(it) }
        
        val entityUpdates = mutableListOf<EntityResolver.EntityUpdate>()
        val trackUpdates = mutableListOf<TrackUpdate>()
        
        byEntity.forEach { (entityKey, obsList) ->
            // Get or create Kalman filter
            val filter = kalmanFilters.getOrPut(entityKey) { 
                KinematicKalmanFilter() 
            }
            
            // Initialize with first observation
            val firstObs = obsList.first()
            if (!filter.getState().isInitialized) {
                firstObs.geometry?.let { filter.initialize(it) }
            }
            
            // MHT update
            val hypotheses = mht.update(entityKey.hashCode().toLong(), obsList, filter)
            val bestHyp = hypotheses.maxByOrNull { it.probability }
            
            // Entity resolution
            val updates = entityResolver.processObservations(obsList)
            entityUpdates.addAll(updates)
            
            // Track updates
            if (bestHyp != null) {
                trackUpdates.add(TrackUpdate(
                    entityKey = entityKey,
                    hypothesis = bestHyp,
                    observations = obsList.map { it.observationId }
                ))
            }
        }
        
        return FusionResult(
            timestamp = Instant.now(),
            entityUpdates = entityUpdates,
            trackUpdates = trackUpdates,
            totalObservations = observations.size
        )
    }

    private fun resolveEntityCandidate(obs: Observation): String {
        return when {
            obs.providerRecordId != null && obs.sourceId.startsWith("adsb") -> "aircraft_${obs.providerRecordId}"
            obs.providerRecordId != null && obs.sourceId.startsWith("ais") -> "vessel_${obs.providerRecordId}"
            obs.providerRecordId != null && obs.sourceId.startsWith("celestrak") -> "satellite_${obs.providerRecordId}"
            else -> "unknown_${obs.observationId}"
        }
    }

    @Serializable
    data class FusionResult(
        val timestamp: Instant,
        val entityUpdates: List<EntityResolver.EntityUpdate>,
        val trackUpdates: List<TrackUpdate>,
        val totalObservations: Int
    )

    @Serializable
    data class TrackUpdate(
        val entityKey: String,
        val hypothesis: MultiHypothesisTracker.Hypothesis,
        val observations: List<String>
    )
}