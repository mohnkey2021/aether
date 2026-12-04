package org.aether.data.sources

import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.datetime.Instant
import kotlinx.datetime.TimeZone
import kotlinx.datetime.Clock
import kotlinx.serialization.Serializable
import kotlinx.serialization.decodeFromString
import kotlinx.serialization.json.Json
import org.aether.common.geo.H3Index
import org.aether.common.geo.H3
import org.aether.common.geo.Wgs84Point
import org.aether.common.result.Result
import org.aether.model.*
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.Executors

/**
 * ADS-B Adapter - adsb.lol / OpenSky per §6, §22
 * Implements SourceAdapterV2 per §21
 */
class AdsbAdapter(
    private val config: AdsbConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("adsb-lol")
    override val provider: ProviderId = ProviderId("adsb-lol")
    override val license: LicenseTag = LicenseTag.FAIR_USE  // Requires G8 sign-off
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC_SENSITIVE
    override val coverage: GeoCoverage = GeoCoverage.global()
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.STREAM, SourceCapability.HEALTH)
    override val authMode: AuthMode = AuthMode.ANONYMOUS
    override val freshnessSla: Duration = Duration.ofSeconds(10)
    override val documentedCadence: Duration = Duration.ofSeconds(5)

    data class AdsbConfig(
        val baseUrl: String = "https://api.adsb.lol/v2",
        val connectTimeout: Duration = Duration.ofSeconds(10),
        val readTimeout: Duration = Duration.ofSeconds(30),
        val maxReconnectAttempts: Int = 5,
        val reconnectBackoffMs: Long = 1000
    )

    private val httpClient = HttpClient.newBuilder()
        .connectTimeout(config.connectTimeout)
        .build()
    private val json = Json { ignoreUnknownKeys = true }
    private val scope = CoroutineScope(Executors.newSingleThreadExecutor().asCoroutineDispatcher())

    override fun stream(scope: Scope): Flow<Observation> = channelFlow {
        val url = "${config.baseUrl}/lat/${scope.centerLat}/lon/${scope.centerLon}/dist/${scope.radiusKm}"
        var lastCursor: String? = null
        
        while (true) {
            try {
                val request = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .header("Accept", "application/json")
                    .header("User-Agent", "AETHER/0.1")
                    .GET()
                    .build()
                
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<AdsbResponse>(response.body())
                    val observations = data.ac.map { aircraft -> aircraft.toObservation() }
                    
                    observations.forEach { obs ->
                        if (lastCursor == null || obs.provenance.retrievalCursor != lastCursor) {
                            trySend(obs)
                            lastCursor = obs.provenance.retrievalCursor
                        }
                    }
                } else if (response.statusCode() == 429) {
                    // Rate limited - exponential backoff
                    Thread.sleep(config.reconnectBackoffMs)
                }
            } catch (e: Exception) {
                // Log and retry with backoff
                Thread.sleep(config.reconnectBackoffMs)
            }
        }
    }.flowOn(scope.coroutineContext)

    override fun poll(scope: Scope, cursor: String?): PollResult {
        // HTTP polling fallback
        val url = "${config.baseUrl}/lat/${scope.centerLat}/lon/${scope.centerLon}/dist/${scope.radiusKm}"
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/json")
            .GET()
            .build()
        
        val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
        
        return if (response.statusCode() == 200) {
            val data = json.decodeFromString<AdsbResponse>(response.body())
            PollResult(
                observations = data.ac.map { it.toObservation() },
                nextCursor = data.now.toString(),
                hasMore = true,
                suggestedPollInterval = documentedCadence!!
            )
        } else {
            PollResult(emptyList(), cursor, false, documentedCadence!!)
        }
    }

    override fun backfill(range: TimeRange, scope: Scope): Page<Observation> {
        // ADSB.lol doesn't support historical backfill via API
        // Would need to use OpenSky historical API if available
        return Page(emptyList(), null, false, 0)
    }

    override fun health(): SourceHealth {
        // Quick health check
        try {
            val request = HttpRequest.newBuilder()
                .uri(URI.create("${config.baseUrl}/health"))
                .GET()
                .build()
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            SourceHealth(
                sourceId = id.value,
                state = if (response.statusCode() == 200) HealthState.HEALTHY else HealthState.DEGRADED,
                lastSuccess = if (response.statusCode() == 200) Some(Instant.now()) else None,
                lastFailure = if (response.statusCode() != 200) Some(Instant.now()) else None,
                failureReason = if (response.statusCode() != 200) Some("HTTP ${response.statusCode()}") else None,
                fallbackInUse = None,
                consecutiveFailures = 0,
                quotaRemaining = None,
                freshnessSeconds = None,
                circuitOpen = false
            )
        } catch (e: Exception) {
            SourceHealth(
                sourceId = id.value,
                state = HealthState.UNAVAILABLE,
                lastSuccess = None,
                lastFailure = Some(Instant.now()),
                failureReason = Some(e.message),
                fallbackInUse = None,
                consecutiveFailures = 1,
                quotaRemaining = None,
                freshnessSeconds = None,
                circuitOpen = true
            )
        }
    }

    override fun discoverCapabilities(): CapabilityManifest {
        return CapabilityManifest(
            sourceId = id.value,
            capabilities = capabilities,
            capabilityDetails = mapOf(
                "stream" to "WebSocket or long-poll",
                "health" to "HTTP /health endpoint"
            )
        )
    }
}

// ADSB.lol response types
@Serializable
data class AdsbResponse(
    val now: Long,
    val messages: Long,
    val aircraft: Int,
    val ac: List<AdsbAircraft>
)

@Serializable
data class AdsbAircraft(
    val hex: String,           // ICAO24
    val flight: String?,       // Callsign
    val lat: Double?,
    val lon: Double?,
    val nic: Int?,             // Navigation Integrity Category
    val rc: Int?,              // Radius of Containment
    val seen_pos: Double?,     // Seconds since position update
    val altitude: Int?,        // Feet
    val baro_altitude: Int?,   // Barometric altitude feet
    val gs: Double?,           // Ground speed knots
    val track: Double?,        // Track angle degrees
    val baro_rate: Int?,       // Vertical rate ft/min
    val squawk: String?,       // Transponder code
    val emergency: String?,    // "none", "7500", "7600", "7700"
    val category: String?,     // Aircraft category
    val nav_qnh: Double?,      // QNH pressure
    val nav_altitude_mcp: Int?, // MCP altitude
    val nav_altitude_fms: Int?, // FMS altitude
    val nav_heading: Double?,  // True heading
    val nav_modes: List<String>?, // Autopilot modes
    val rssi: Double?          // Signal strength
) {
    fun toObservation(): Observation {
        val now = Instant.now()
        val geo = Wgs84Point(latitude = lat!!, longitude = lon!!, height = (altitude!! * 0.3048).toDouble()) // Convert ft to m
        val h3Cell = H3.latLonToCell(lat!!, lon!!, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "adsb-lol",
            providerRecordId = Some(hex),
            provenance = Provenance(
                sourceId = "adsb-lol",
                providerId = "adsb-lol",
                datasetId = "adsb-realtime",
                adapterVersion = "1.0",
                retrievalCursor = Some(now.toString()),
                tObserved = now,
                tIngested = now,
                tPublished = None,
                tEvent = now,
                tProcessed = None,
                transformationLineage = None,
                sourceVersion = "1.0",
                quality = QualityFlags(
                    quality = ObservationQuality.HIGH,
                    isPreliminary = false,
                    isRevised = false,
                    hasConflictingSources = false,
                    validationWarnings = emptyList()
                )
            ),
            license = LicenseInfo(
                tag = LicenseTag.FAIR_USE,
                attributionText = Some("Data from adsb.lol"),
                licenseUrl = Some("https://adsb.lol"),
                commercialUsePermitted = false,
                redistributionPermitted = false,
                customLicenseText = None
            ),
            privacyClass = PrivacyClass.PUBLIC_SENSITIVE,
            tEvent = now,
            tObserved = now,
            tIngested = now,
            geometry = Some(geo),
            polygon = None,
            uncertainty = Uncertainty.Radius(meters = (nic?.let { 1852.0 / (1 << it) } ?: 1000.0)), // NM to meters
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = "SI",
            variableId = Some("adsb-aircraft"),
            payload = None,
            confidence = 95
        )
    }
}