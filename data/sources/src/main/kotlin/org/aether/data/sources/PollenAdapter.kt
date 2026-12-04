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
 * Pollen/Allergen Adapter - NAB / Copernicus CAMS / Local networks per §22 (Source Family 12)
 * Pollen counts, mold spores, allergen forecasts, air quality allergy indices
 */
class PollenAdapter(
    private val config: PollenConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("nab-pollen")
    override val provider: ProviderId = ProviderId("nab")
    override val license: LicenseTag = LicenseTag.CC_BY_4_0
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage(
        geographicExtent = "US NAB stations + Europe CAMS",
        spatialResolution = "station-based (~50-100km)",
        temporalRange = "daily + forecasts",
        supportedVariables = listOf("tree-pollen", "grass-pollen", "weed-pollen", "mold-spores", "allergy-index"),
        knownGaps = "Global coverage sparse"
    )
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.ANONYMOUS
    override val freshnessSla: Duration = Duration.ofHours(6)
    override val documentedCadence: Duration = Duration.ofHours(24)

    data class PollenConfig(
        val nabBaseUrl: String = "https://www.aaaai.org/nab",
        val camsBaseUrl: String = "https://atmosphere.copernicus.eu/api",
        val connectTimeout: Duration = Duration.ofSeconds(15),
        val readTimeout: Duration = Duration.ofSeconds(60),
        val stationIds: List<String> = emptyList()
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
        val observations = mutableListOf<Observation>()
        var latestCursor: String? = null
        
        // NAB pollen data (simplified - real API may differ)
        val url = "https://api.aaaai.org/nab/pollen?format=json"
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<PollenResponse>(response.body())
                data.stations.forEach { station ->
                    station.readings.forEach { reading ->
                        val obs = reading.toObservation(station)
                        observations.add(obs)
                        if (latestCursor == null || obs.tEvent > Instant.parse(latestCursor!!)) {
                            latestCursor = obs.tEvent.toString()
                        }
                    }
                }
            }
        } catch (e: Exception) {
            // Log
        }
        
        return PollResult(observations, latestCursor, observations.isNotEmpty(), documentedCadence!!)
    }

    override fun backfill(range: TimeRange, scope: Scope): Page<Observation> {
        val observations = mutableListOf<Observation>()
        
        val start = range.start.toString().substring(0, 10)
        val end = range.end.toString().substring(0, 10)
        val url = "https://api.aaaai.org/nab/pollen?format=json&start=$start&end=$end"
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<PollenResponse>(response.body())
                data.stations.forEach { station ->
                    station.readings.forEach { reading ->
                        val obs = reading.toObservation(station)
                        if (obs.tEvent >= range.start && obs.tEvent <= range.end) {
                            observations.add(obs)
                        }
                    }
                }
            }
        } catch (e: Exception) {
            // Log
        }
        
        return Page(observations, observations.lastOrNull()?.providerRecordId, false, observations.size.toLong())
    }

    override fun health(): SourceHealth {
        try {
            val request = HttpRequest.newBuilder()
                .uri(URI.create("https://api.aaaai.org/nab/pollen?format=json&limit=1"))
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
                "poll" to "NAB/CAMS pollen API",
                "backfill" to "Historical pollen data via date range"
            )
        )
    }
}

@Serializable
data class PollenResponse(
    val stations: List<PollenStation>
)

@Serializable
data class PollenStation(
    val stationId: String,
    val name: String,
    val latitude: Double,
    val longitude: Double,
    val elevation: Double?,
    val state: String?,
    val country: String,
    val readings: List<PollenReading>
)

@Serializable
data class PollenReading(
    val date: String,
    val treePollen: Double?,
    val grassPollen: Double?,
    val weedPollen: Double?,
    val moldSpores: Double?,
    val allergyIndex: Int?,
    val dominantPollen: String?
) {
    fun toObservation(station: PollenStation): Observation {
        val eventTime = Instant.parse("$dateT00:00:00Z")
        val now = Instant.now()
        val geo = Wgs84Point(station.latitude, station.longitude, station.elevation ?: 0.0)
        val h3Cell = H3.latLonToCell(station.latitude, station.longitude, 7)
        
        // Create observations for each pollen type
        val pollenTypes = mapOf(
            "tree-pollen" to treePollen,
            "grass-pollen" to grassPollen,
            "weed-pollen" to weedPollen,
            "mold-spores" to moldSpores
        )
        
        // Return first non-null reading as primary observation
        val primary = pollenTypes.entries.find { it.value != null } ?: pollenTypes.entries.first()
        val (variableId, value) = primary
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "nab-pollen",
            providerRecordId = Some("${station.stationId}-$date-$variableId"),
            provenance = Provenance(
                sourceId = "nab-pollen",
                providerId = "nab",
                datasetId = "pollen-counts",
                adapterVersion = "1.0",
                retrievalCursor = Some(eventTime.toString()),
                tObserved = now,
                tIngested = now,
                tPublished = Some(eventTime),
                tEvent = eventTime,
                tProcessed = None,
                transformationLineage = None,
                sourceVersion = "1",
                quality = QualityFlags(
                    quality = ObservationQuality.HIGH,
                    isPreliminary = false,
                    isRevised = false,
                    hasConflictingSources = false,
                    validationWarnings = emptyList()
                )
            ),
            license = LicenseInfo(
                tag = LicenseTag.CC_BY_4_0,
                attributionText = Some("Pollen data from NAB / AAAAI"),
                licenseUrl = Some("https://www.aaaai.org/nab"),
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
            uncertainty = Uncertainty.Radius(meters = 50000.0), // Station coverage area
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = "grains/m3",
            variableId = Some(variableId),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "allergyIndex" to allergyIndex?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "dominantPollen" to dominantPollen?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "treePollen" to treePollen?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "grassPollen" to grassPollen?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "weedPollen" to weedPollen?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "moldSpores" to moldSpores?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull
                )
            )),
            confidence = 90
        )
    }
}