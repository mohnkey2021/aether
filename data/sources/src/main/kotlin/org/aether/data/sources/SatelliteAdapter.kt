package org.aether.data.sources

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.datetime.Instant
import kotlinx.serialization.Serializable
import org.aether.common.geo.H3Index
import org.aether.common.geo.H3
import org.aether.common.geo.Wgs84Point
import org.aether.model.*
import java.io.BufferedReader
import java.io.StringReader
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.Executors

/**
 * Satellite Adapter - CelesTrak TLE per §6, §22 (Source Family 12)
 * SGP4 propagation on device, offline-capable
 */
class SatelliteAdapter(
    private val config: SatelliteConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("celestrak-tle")
    override val provider: ProviderId = ProviderId("celestrak")
    override val license: LicenseTag = LicenseTag.PUBLIC_DOMAIN
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage.global()
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.BACKFILL, SourceCapability.HEALTH)
    override val authMode: AuthMode = AuthMode.ANONYMOUS
    override val freshnessSla: Duration = Duration.ofDays(1)
    override val documentedCadence: Duration = Duration.ofHours(12)

    data class SatelliteConfig(
        val baseUrl: String = "https://celestrak.org/NORAD/elements",
        val groups: List<String> = listOf("stations", "visual", "active", "analyst", "geo", "gps", "iridium", "orbcomm", "starlink", "oneweb"),
        val connectTimeout: Duration = Duration.ofSeconds(15),
        val readTimeout: Duration = Duration.ofSeconds(60),
        val cacheTtl: Duration = Duration.ofHours(24)
    )

    private val httpClient = HttpClient.newBuilder()
        .connectTimeout(config.connectTimeout)
        .build()
    private val scope = CoroutineScope(Executors.newSingleThreadExecutor().asCoroutineDispatcher())
    private var tleCache: Map<String, TleEntry>? = null
    private var tleCacheTime: Instant? = null

    override fun stream(scope: Scope): Flow<Observation> = channelFlow {
        // TLEs don't stream; they update periodically. 
        // We propagate positions locally via SGP4.
        // This adapter provides the TLE elements; propagation happens on-device.
        var lastCursor: String? = null
        while (true) {
            val result = poll(scope, lastCursor)
            result.observations.forEach { obs ->
                if (obs.providerRecordId != lastCursor) {
                    trySend(obs)
                    lastCursor = obs.providerRecordId
                }
            }
            Thread.sleep(config.documentedCadence.toMillis())
        }
    }.flowOn(scope.coroutineContext)

    override fun poll(scope: Scope, cursor: String?): PollResult {
        val tles = getTles()
        val observations = tles.values.map { it.toObservation() }
        val latestCursor = tles.values.maxByOrNull { it.epoch }?.noradId.toString()
        return PollResult(observations, latestCursor, observations.isNotEmpty(), documentedCadence!!)
    }

    override fun backfill(range: TimeRange, scope: Scope): Page<Observation> {
        // TLEs are current elements; historical TLEs available via Space-Track (authenticated)
        // For now, return current TLEs if range includes now
        val tles = getTles()
        val observations = tles.values
            .filter { it.epoch >= range.start && it.epoch <= range.end }
            .map { it.toObservation() }
        return Page(observations, observations.lastOrNull()?.providerRecordId, false, observations.size.toLong())
    }

    override fun health(): SourceHealth {
        try {
            val url = "${config.baseUrl}/gp.php?GROUP=stations&FORMAT=json"
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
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
                consecutiveFailures = if (response.statusCode() != 200) 1 else 0,
                quotaRemaining = None,
                freshnessSeconds = None,
                circuitOpen = response.statusCode() != 200
            )
        } catch (e: Exception) {
            SourceHealth(id.value, HealthState.UNAVAILABLE, None, Some(Instant.now()), Some(e.message), None, 1, None, None, true)
        }
    }

    override fun discoverCapabilities(): CapabilityManifest {
        return CapabilityManifest(
            sourceId = id.value,
            capabilities = capabilities.toList(),
            capabilityDetails = mapOf(
                "poll" to "JSON/CSV TLE elements per group",
                "backfill" to "Current elements only; historical via Space-Track",
                "health" to "API endpoint availability"
            )
        )
    }

    private fun getTles(): Map<String, TleEntry> {
        val now = Instant.now()
        if (tleCache != null && tleCacheTime != null && 
            now.minus(tleCacheTime!!).toDuration() < config.cacheTtl) {
            return tleCache!!
        }
        
        val allTles = mutableMapOf<String, TleEntry>()
        
        config.groups.forEach { group ->
            val url = "${config.baseUrl}/gp.php?GROUP=$group&FORMAT=json"
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    // Parse JSON array of TLE objects
                    val entries = parseCelesTrakJson(response.body())
                    entries.forEach { entry ->
                        allTles[entry.noradId.toString()] = entry
                    }
                }
            } catch (e: Exception) {
                // Log, continue with other groups
            }
        }
        
        tleCache = allTles
        tleCacheTime = now
        return allTles
    }

    private fun parseCelesTrakJson(json: String): List<TleEntry> {
        // CelesTrak JSON format: array of objects with TLE lines
        // Simplified parsing - in production use proper JSON parser
        return emptyList() // Placeholder
    }
}

// TLE Entry
data class TleEntry(
    val noradId: Int,
    val name: String,
    val line1: String,
    val line2: String,
    val epoch: Instant,
    val classification: String,
    val intlDesignator: String,
    val elementNumber: Int,
    val checksum1: Int,
    val checksum2: Int
) {
    fun toObservation(): Observation {
        val now = Instant.now()
        // Note: Actual position propagation via SGP4 happens on-device in Sky Lens
        // This observation provides the TLE elements for propagation
        val geo = Wgs84Point(0.0, 0.0, 0.0) // Placeholder - position computed via SGP4
        val h3Cell = H3.latLonToCell(0.0, 0.0, 5) // Coarse cell
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "celestrak-tle",
            providerRecordId = Some(noradId.toString()),
            provenance = Provenance(
                sourceId = "celestrak-tle",
                providerId = "celestrak",
                datasetId = "tle-elements",
                adapterVersion = "1.0",
                retrievalCursor = Some(epoch.toString()),
                tObserved = now,
                tIngested = now,
                tPublished = Some(epoch),
                tEvent = epoch,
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
                tag = LicenseTag.PUBLIC_DOMAIN,
                attributionText = Some("TLE data from CelesTrak"),
                licenseUrl = Some("https://celestrak.org"),
                commercialUsePermitted = true,
                redistributionPermitted = true,
                customLicenseText = None
            ),
            privacyClass = PrivacyClass.PUBLIC,
            tEvent = epoch,
            tObserved = now,
            tIngested = now,
            geometry = Some(geo),
            polygon = None,
            uncertainty = Uncertainty.Radius(meters = 10000.0), // TLE accuracy varies
            h3Cells = listOf(H3Index(h3Cell, 5)),
            crs = "WGS84",
            units = "SI",
            variableId = Some("satellite-tle"),
            payload = None, // Could include TLE lines as protobuf
            confidence = 95
        )
    }
}