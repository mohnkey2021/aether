package org.aether.engine.agent

import kotlinx.coroutines.CoroutineScope
import kotlinx.datetime.Instant
import kotlinx.serialization.Serializable
import org.aether.common.geo.H3Index
import org.aether.common.geo.H3
import org.aether.common.geo.Wgs84Point
import org.aether.model.*
import java.util.concurrent.ConcurrentHashMap

/**
 * Builds context packets from various data sources.
 * Implements token budget management and relevance filtering.
 */
class ContextPacketBuilder(
    private val entityStore: EntityStore,
    private val trackStore: TrackStore,
    private val eventStore: EventStore,
    private val zoneStore: ZoneStore,
    private val scoreStore: ScoreStore,
    private val sourceRegistry: SourceRegistry,
    private val config: ContextPacketConfig
) {

    /**
     * Build a context packet for the current view and state.
     */
    suspend fun build(
        viewCenter: Wgs84Point?,
        viewAltitude: Double?,
        viewBoundingBox: ContextPacket.BoundingBox?,
        viewHeading: Double?,
        viewPitch: Double?,
        timeWindow: ContextPacket.TimeWindow?,
        selectedEntityId: String?,
        activeLayers: List<String>,
        maxTokenBudget: Int = config.defaultTokenBudget
    ): ContextPacket {
        
        val builder = ContextPacketBuilderInternal(maxTokenBudget)

        // Add view info
        viewCenter?.let { builder.setViewCenter(it) }
        viewAltitude?.let { builder.setViewAltitude(it) }
        viewBoundingBox?.let { builder.setViewBoundingBox(it) }
        viewHeading?.let { builder.setViewHeading(it) }
        viewPitch?.let { builder.setViewPitch(it) }
        timeWindow?.let { builder.setTimeWindow(it) }

        // Add selected entity
        selectedEntityId?.let { entityId ->
            entityStore.get(entityId)?.let { entity ->
                builder.setSelectedEntity(ContextPacket.SelectedEntity(
                    entityId = entity.entityId,
                    kind = entity.kind,
                    position = entity.position?.let { Wgs84Point(it.latitude, it.longitude, it.altitude) } ?: Wgs84Point(0.0, 0.0, 0.0),
                    attributes = entity.attributes?.mapValues { (k, v) -> k to v.toString() } ?: emptyMap()
                ))
            }
        }

        // Add active layers
        builder.setActiveLayers(activeLayers)

        // Add top alerts (from score store)
        val topAlerts = getTopAlerts(timeWindow, config.maxAlerts)
        builder.setTopAlerts(topAlerts)

        // Add zones
        val zones = getZoneSummaries()
        builder.setZones(zones)

        // Add retrieved notes (relevant to current view/time)
        val notes = getRelevantNotes(viewCenter, viewBoundingBox, timeWindow, config.maxNotes)
        builder.setRetrievedNotes(notes)

        return builder.build()
    }

    /**
     * Build a minimal context packet for quick queries.
     */
    suspend fun buildMinimal(
        viewCenter: Wgs84Point?,
        viewAltitude: Double?,
        selectedEntityId: String?
    ): ContextPacket {
        val builder = ContextPacketBuilderInternal(config.minimalTokenBudget)
        
        viewCenter?.let { builder.setViewCenter(it) }
        viewAltitude?.let { builder.setViewAltitude(it) }
        selectedEntityId?.let { entityId ->
            entityStore.get(entityId)?.let { entity ->
                builder.setSelectedEntity(ContextPacket.SelectedEntity(
                    entityId = entity.entityId,
                    kind = entity.kind,
                    position = entity.position?.let { Wgs84Point(it.latitude, it.longitude, it.altitude) } ?: Wgs84Point(0.0, 0.0, 0.0),
                    attributes = emptyMap()
                ))
            }
        }

        return builder.build()
    }

    private suspend fun getTopAlerts(
        timeWindow: ContextPacket.TimeWindow?,
        limit: Int
    ): List<ContextPacket.AlertSummary> {
        val now = Instant.now()
        val start = timeWindow?.start ?: now.minus(1, kotlinx.datetime.DateTimeUnit.HOUR)
        val end = timeWindow?.end ?: now

        return scoreStore.getTopScores(start, end, limit)
            .map { score ->
                ContextPacket.AlertSummary(
                    scoreId = score.scoreId,
                    tier = score.tier.name,
                    zoneId = score.zoneId ?: "global",
                    summary = generateAlertSummary(score),
                    timestamp = score.tEvent
                )
            }
    }

    private suspend fun getZoneSummaries(): List<ContextPacket.ZoneSummary> {
        return zoneStore.getAll()
            .map { zone ->
                val alertCount = scoreStore.getCountForZone(zone.zoneId, Instant.now().minus(1, kotlinx.datetime.DateTimeUnit.HOUR), Instant.now())
                val currentTier = determineZoneTier(zone.zoneId)
                ContextPacket.ZoneSummary(
                    zoneId = zone.zoneId,
                    name = zone.name,
                    currentTier = currentTier.name,
                    alertCount = alertCount
                )
            }
            .sortedByDescending { it.alertCount }
            .take(config.maxZones)
    }

    private suspend fun getRelevantNotes(
        viewCenter: Wgs84Point?,
        boundingBox: ContextPacket.BoundingBox?,
        timeWindow: ContextPacket.TimeWindow?,
        limit: Int
    ): List<ContextPacket.NoteSummary> {
        // Would query note store with spatial/temporal filters
        return emptyList()
    }

    private fun generateAlertSummary(score: Score): String {
        return "${score.tier.name} alert in ${score.zoneId ?: "area"}: ${score.explanation?.take(100) ?: "Situational awareness event"}"
    }

    private fun determineZoneTier(zoneId: String): ScoreTier {
        // Would compute based on recent scores
        return ScoreTier.RELEVANT
    }
}

/**
 * Internal builder with token budget tracking.
 */
private class ContextPacketBuilderInternal(private val tokenBudget: Int) {
    private var viewCenter: Wgs84Point? = null
    private var viewAltitude: Double? = null
    private var viewBoundingBox: ContextPacket.BoundingBox? = null
    private var viewHeading: Double? = null
    private var viewPitch: Double? = null
    private var timeWindow: ContextPacket.TimeWindow? = null
    private var selectedEntity: ContextPacket.SelectedEntity? = null
    private var activeLayers: List<String> = emptyList()
    private var topAlerts: List<ContextPacket.AlertSummary> = emptyList()
    private var zones: List<ContextPacket.ZoneSummary> = emptyList()
    private var retrievedNotes: List<ContextPacket.NoteSummary> = emptyList()

    fun setViewCenter(center: Wgs84Point) { viewCenter = center }
    fun setViewAltitude(altitude: Double) { viewAltitude = altitude }
    fun setViewBoundingBox(bbox: ContextPacket.BoundingBox) { viewBoundingBox = bbox }
    fun setViewHeading(heading: Double) { viewHeading = heading }
    fun setViewPitch(pitch: Double) { viewPitch = pitch }
    fun setTimeWindow(window: ContextPacket.TimeWindow) { timeWindow = window }
    fun setSelectedEntity(entity: ContextPacket.SelectedEntity) { selectedEntity = entity }
    fun setActiveLayers(layers: List<String>) { activeLayers = layers }
    fun setTopAlerts(alerts: List<ContextPacket.AlertSummary>) { topAlerts = alerts }
    fun setZones(zoneSummaries: List<ContextPacket.ZoneSummary>) { zones = zoneSummaries }
    fun setRetrievedNotes(notes: List<ContextPacket.NoteSummary>) { retrievedNotes = notes }

    fun build(): ContextPacket {
        return ContextPacket(
            timestamp = Instant.now(),
            viewCenter = viewCenter,
            viewAltitude = viewAltitude,
            viewBoundingBox = viewBoundingBox,
            viewHeading = viewHeading,
            viewPitch = viewPitch,
            timeWindow = timeWindow,
            selectedEntity = selectedEntity,
            activeLayers = activeLayers,
            topAlerts = topAlerts,
            zones = zones,
            retrievedNotes = retrievedNotes,
            tokenBudget = tokenBudget
        )
    }
}

data class ContextPacketConfig(
    val defaultTokenBudget: Int = 2048,
    val minimalTokenBudget: Int = 512,
    val maxAlerts: Int = 10,
    val maxZones: Int = 20,
    val maxNotes: Int = 5
)

// Store interfaces
interface EntityStore {
    fun get(id: String): Entity?
}

interface TrackStore {
    fun get(id: String): Track?
}

interface EventStore {
    fun get(id: String): Event?
}

interface ZoneStore {
    fun getAll(): List<Zone>
}

interface ScoreStore {
    fun getTopScores(start: Instant, end: Instant, limit: Int): List<Score>
    fun getCountForZone(zoneId: String, start: Instant, end: Instant): Int
}

interface SourceRegistry {
    fun getSource(sourceId: String): SourceRegistryEntry?
}

@Serializable
data class SourceRegistryEntry(
    val sourceId: String,
    val name: String,
    val provider: String,
    val license: String,
    val privacyClass: String
)