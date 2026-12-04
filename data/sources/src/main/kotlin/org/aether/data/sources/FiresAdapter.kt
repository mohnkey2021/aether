package org.aether.data.sources

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.datetime.Instant
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.aether.common.geo.H3Index
import org.aether.common.geo.H3
import org.aether.common.geo.Wgs84Point
import org.aether.model.*
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.Executors

/**
 * Active Fires Adapter - NASA FIRMS per §6, §22 (Source Family 5)
 * Near-real-time MODIS/VIIRS fire data via Area API or Map Key
 */
class FiresAdapter(
    private val config: FiresConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("nasa-firms")
    override val provider: ProviderId = ProviderId("nasa")
    override val license: LicenseTag = LicenseTag.CC_BY_4_0
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage.global()
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.BACKFILL, SourceCapability.HEALTH)
    override val authMode: AuthMode = AuthMode.API_KEY
    override val freshnessSla: Duration = Duration.ofHours(3)
    override val documentedCadence: Duration = Duration.ofHours(1)

    data class FiresConfig(
        val mapKey: String,  // Required for FIRMS API
        val baseUrl: String = "https://firms.modaps.eosdis.nasa.gov/api/area",
        val sources: List<String> = listOf("MODIS_NRT", "VIIRS_SNPP_NRT", "VIIRS_NOAA20_NRT"),
        val areaKm2: Double = 1000000.0,  // Default global-ish
        val dayRange: Int = 1,
        val connectTimeout: Duration = Duration.ofSeconds(15),
        val readTimeout: Duration = Duration.ofSeconds(60)
    )

    private val httpClient = HttpClient.newBuilder()
        .connectTimeout(config.connectTimeout)
        .build()
    private val json = Json { ignoreUnknownKeys = true }
    private val scope = CoroutineScope(Executors.newSingleThreadExecutor().asCoroutineDispatcher())

    override fun stream(scope: Scope): Flow<Observation> = channelFlow {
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
        // FIRMS Area API: /api/area/csv/{MAP_KEY}/{SOURCE}/{LAT},{LON},{AREA_KM2}/{DAY_RANGE}
        val centerLat = scope.centerLat
        val centerLon = scope.centerLon
        val observations = mutableListOf<Observation>()
        var latestCursor: String? = null
        
        config.sources.forEach { source ->
            val url = "${config.baseUrl}/csv/${config.mapKey}/${source}/${centerLat},${centerLon},${config.areaKm2}/${config.dayRange}"
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "text/csv")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val lines = response.body().split("\n")
                    if (lines.size > 1) {
                        val headers = lines[0].split(",").map { it.trim() }
                        lines.drop(1).filter { it.isNotBlank() }.forEach { line ->
                            val values = line.split(",").map { it.trim() }
                            if (values.size == headers.size) {
                                val map = headers.zip(values).toMap()
                                val obs = map.toObservation(source)
                                observations.add(obs)
                                if (latestCursor == null || obs.tEvent > Instant.parse(latestCursor!!)) {
                                    latestCursor = obs.tEvent.toString()
                                }
                            }
                        }
                    }
                }
            } catch (e: Exception) {
                // Log error, continue with other sources
            }
        }
        
        return PollResult(observations, latestCursor, observations.isNotEmpty(), documentedCadence!!)
    }

    override fun backfill(range: TimeRange, scope: Scope): Page<Observation> {
        val dayRange = (range.end.epochMilliseconds - range.start.epochMilliseconds) / (1000 * 60 * 60 * 24)
        val observations = mutableListOf<Observation>()
        
        config.sources.forEach { source ->
            val url = "${config.baseUrl}/csv/${config.mapKey}/${source}/${scope.centerLat},${scope.centerLon},${config.areaKm2}/${dayRange.toInt()}"
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "text/csv")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val lines = response.body().split("\n")
                    if (lines.size > 1) {
                        val headers = lines[0].split(",").map { it.trim() }
                        lines.drop(1).filter { it.isNotBlank() }.forEach { line ->
                            val values = line.split(",").map { it.trim() }
                            if (values.size == headers.size) {
                                val map = headers.zip(values).toMap()
                                val obs = map.toObservation(source)
                                if (obs.tEvent >= range.start && obs.tEvent <= range.end) {
                                    observations.add(obs)
                                }
                            }
                        }
                    }
                }
            } catch (e: Exception) {
                // Log error
            }
        }
        
        return Page(observations, observations.lastOrNull()?.providerRecordId, false, observations.size.toLong())
    }

    override fun health(): SourceHealth {
        try {
            val url = "${config.baseUrl}/csv/${config.mapKey}/${config.sources[0]}/0,0,1/1"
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
                "poll" to "CSV Area API with map key",
                "backfill" to "Historical CSV via day_range parameter",
                "health" to "API endpoint availability"
            )
        )
    }
}

// CSV parsing extension
private fun Map<String, String>.toObservation(source: String): Observation {
    val latitude = this["latitude"]?.toDoubleOrNull() ?: 0.0
    val longitude = this["longitude"]?.toDoubleOrNull() ?: 0.0
    val brightness = this["brightness"]?.toDoubleOrNull() ?: 0.0
    val scan = this["scan"]?.toDoubleOrNull() ?: 1.0
    val track = this["track"]?.toDoubleOrNull() ?: 1.0
    val acqDate = this["acq_date"] ?: ""
    val acqTime = this["acq_time"]?.padStart(4, '0') ?: "0000"
    val satellite = this["satellite"] ?: "unknown"
    val instrument = this["instrument"] ?: "unknown"
    val confidence = this["confidence"]?.toIntOrNull() ?: 50
    val version = this["version"] ?: "1.0"
    val brightT31 = this["bright_t31"]?.toDoubleOrNull() ?: 0.0
    val frp = this["frp"]?.toDoubleOrNull() ?: 0.0
    
    // Parse acquisition datetime
    val dateTimeStr = "$acqDate ${acqTime.substring(0,2)}:${acqTime.substring(2,4)}:00"
    val eventTime = Instant.parse(dateTimeStr.replace(" ", "T") + "Z")
    val now = Instant.now()
    
    val geo = Wgs84Point(latitude, longitude, 0.0)
    val h3Cell = H3.latLonToCell(latitude, longitude, 7)
    
    // Uncertainty based on satellite/instrument
    val uncertaintyMeters = when {
        instrument == "VIIRS" -> 375.0  // VIIRS 375m resolution
        instrument == "MODIS" -> 1000.0 // MODIS 1km resolution
        else -> 1000.0
    }
    
    return Observation(
        observationId = java.util.UUID.randomUUID().toString(),
        sourceId = "nasa-firms",
        providerRecordId = Some("$source-$latitude-$longitude-$acqDate-$acqTime"),
        provenance = Provenance(
            sourceId = "nasa-firms",
            providerId = "nasa",
            datasetId = "firms-$source",
            adapterVersion = "1.0",
            retrievalCursor = Some(eventTime.toString()),
            tObserved = now,
            tIngested = now,
            tPublished = Some(eventTime),
            tEvent = eventTime,
            tProcessed = None,
            transformationLineage = None,
            sourceVersion = version,
            quality = QualityFlags(
                quality = if (confidence >= 80) ObservationQuality.HIGH else ObservationQuality.MEDIUM,
                isPreliminary = true,
                isRevised = false,
                hasConflictingSources = false,
                validationWarnings = emptyList()
            )
        ),
        license = LicenseInfo(
            tag = LicenseTag.CC_BY_4_0,
            attributionText = Some("Fire data from NASA FIRMS"),
            licenseUrl = Some("https://firms.modaps.eosdis.nasa.gov"),
            commercialUsePermitted = true,
            redistributionPermitted = true,
            customLicenseText = None
        ),
        privacyClass = PrivacyClass.PUBLIC,
        tEvent = eventTime,
        tObserved = now,
        tIngested = now,
        geometry = Some(geo),
        polygon = None,
        uncertainty = Uncertainty.Radius(meters = uncertaintyMeters),
        h3Cells = listOf(H3Index(h3Cell, 7)),
        crs = "WGS84",
        units = "SI",
        variableId = Some("fire-hotspot"),
        payload = None,
        confidence = confidence
    )
}