package org.aether.data.sources

import kotlinx.coroutines.flow.Flow
import kotlinx.datetime.Instant
import kotlinx.serialization.Serializable
import org.aether.common.geo.H3Index
import org.aether.common.geo.Wgs84Polygon
import org.aether.model.LicenseTag
import org.aether.model.PrivacyClass
import java.time.Duration

/**
 * SourceAdapterV2 per §21 - Extended contract with capability discovery,
 * acquisition metadata, and resilience patterns
 */
interface SourceAdapterV2 {
    val id: SourceId
    val provider: ProviderId
    val license: LicenseTag
    val privacyClass: PrivacyClass
    val coverage: GeoCoverage
    val capabilities: Set<Capability>
    val authMode: AuthMode
    val freshnessSla: Duration?
    val documentedCadence: Duration?
    
    fun stream(scope: Scope): Flow<Observation>
    fun poll(scope: Scope, cursor: String?): PollResult
    fun backfill(range: TimeRange, scope: Scope): Page<Observation>
    fun health(): SourceHealth
    fun discoverCapabilities(): CapabilityManifest
}

@Serializable
data class SourceId(val value: String)

@Serializable
data class ProviderId(val value: String)

@Serializable
data class GeoCoverage(
    val geographicExtent: String = "global",
    val spatialResolution: String = "variable",
    val temporalRange: String = "realtime",
    val supportedVariables: List<String> = emptyList(),
    val knownGaps: String = ""
) {
    companion object {
        fun global() = GeoCoverage()
    }
}

enum class Capability {
    STREAM,      // Push/WebSocket/SSE
    POLL,        // REST/OGC API with cursors
    BACKFILL,    // Historical range queries
    HEALTH       // Health/status endpoint
}

enum class AuthMode {
    ANONYMOUS,
    API_KEY,
    OAUTH,
    LOCAL_AUTH
}

@Serializable
data class Scope(
    val centerLat: Double = 0.0,
    val centerLon: Double = 0.0,
    val radiusKm: Double = 1000.0,
    val h3Cells: List<H3Index> = emptyList(),
    val boundingPolygon: Wgs84Polygon? = null,
    val tStart: Instant? = null,
    val tEnd: Instant? = null,
    val layerIds: List<String> = emptyList(),
    val maxResults: Int = 1000
)

@Serializable
data class PollResult(
    val observations: List<Observation>,
    val nextCursor: String?,
    val hasMore: Boolean,
    val suggestedPollInterval: Duration
)

@Serializable
data class Page(
    val observations: List<Observation>,
    val nextCursor: String?,
    val hasMore: Boolean,
    val totalEstimate: Long
)

@Serializable
data class TimeRange(
    val start: Instant,
    val end: Instant
)

@Serializable
data class SourceHealth(
    val sourceId: String,
    val state: HealthState,
    val lastSuccess: Instant?,
    val lastFailure: Instant?,
    val failureReason: String?,
    val fallbackInUse: String?,
    val consecutiveFailures: Int,
    val quotaRemaining: Long?,
    val freshnessSeconds: Double?,
    val circuitOpen: Boolean
)

enum class HealthState {
    HEALTHY,
    DEGRADED,
    STALE,
    UNAVAILABLE
}

@Serializable
data class CapabilityManifest(
    val sourceId: String,
    val capabilities: List<Capability>,
    val capabilityDetails: Map<String, String>
)

// Re-export Observation from model
typealias Observation = org.aether.model.Observation
typealias Provenance = org.aether.model.Provenance
typealias LicenseInfo = org.aether.model.LicenseInfo
typealias QualityFlags = org.aether.model.QualityFlags
typealias ObservationQuality = org.aether.model.ObservationQuality
typealias Wgs84Point = org.aether.common.geo.Wgs84Point
typealias Wgs84Polygon = org.aether.common.geo.Wgs84Polygon
typealias Uncertainty = org.aether.common.geo.Uncertainty
typealias H3Index = org.aether.common.geo.H3Index