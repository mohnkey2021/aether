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
 * Aviation NOTAM Adapter - FAA NOTAM / ICAO / Eurocontrol per §22 (Source Family 10)
 * NOTAMs, TFRs, airspace restrictions, airport conditions, runway closures
 */
class AviationNotamAdapter(
    private val config: AviationNotamConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("faa-notam")
    override val provider: ProviderId = ProviderId("faa")
    override val license: LicenseTag = LicenseTag.PUBLIC_DOMAIN
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage(
        geographicExtent = "US FAA + ICAO global",
        spatialResolution = "airport/FIR level",
        temporalRange = "realtime + historical",
        supportedVariables = listOf("notam", "tfr", "airspace-restriction", "runway-closure", "airport-condition"),
        knownGaps = "Non-ICAO states limited"
    )
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.ANONYMOUS
    override val freshnessSla: Duration = Duration.ofMinutes(5)
    override val documentedCadence: Duration = Duration.ofMinutes(1)

    data class AviationNotamConfig(
        val faaBaseUrl: String = "https://notams.aim.faa.gov/notamSearch",
        val icaoBaseUrl: String = "https://www.notams.faa.gov/dinsQueryWeb",
        val connectTimeout: Duration = Duration.ofSeconds(15),
        val readTimeout: Duration = Duration.ofSeconds(60),
        val icaoCodes: List<String> = emptyList() // Empty = all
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
        
        // FAA NOTAM API (simplified - real API requires specific endpoints)
        val url = "${config.faaBaseUrl}/api/notams?format=json&icao=${config.icaoCodes.joinToString(",").ifEmpty { "all" }}&startDate=${Instant.now().minus(1, kotlinx.datetime.DateTimeUnit.HOUR).toString().substring(0,19)}&endDate=${Instant.now().toString().substring(0,19)}"
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<NotamResponse>(response.body())
                data.notams.forEach { notam ->
                    val obs = notam.toObservation()
                    observations.add(obs)
                    if (latestCursor == null || obs.tEvent > Instant.parse(latestCursor!!)) {
                        latestCursor = obs.tEvent.toString()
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
        
        val start = range.start.toString().substring(0, 19)
        val end = range.end.toString().substring(0, 19)
        val url = "${config.faaBaseUrl}/api/notams?format=json&icao=${config.icaoCodes.joinToString(",").ifEmpty { "all" }}&startDate=$start&endDate=$end"
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<NotamResponse>(response.body())
                data.notams.forEach { notam ->
                    val obs = notam.toObservation()
                    if (obs.tEvent >= range.start && obs.tEvent <= range.end) {
                        observations.add(obs)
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
                .uri(URI.create("${config.faaBaseUrl}/api/notams?format=json&limit=1"))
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
                "poll" to "FAA NOTAM Search API",
                "backfill" to "Historical NOTAMs via date range"
            )
        )
    }
}

@Serializable
data class NotamResponse(
    val notams: List<NotamData>,
    val count: Int
)

@Serializable
data class NotamData(
    val notamId: String,
    val icaoId: String,
    val series: String,
    val number: String,
    val type: String, // "NOTAM", "TFR", "AIRSPACE"
    val status: String, // "ACTIVE", "EXPIRED", "CANCELLED"
    val condition: String,
    val traffic: String,
    val purpose: String,
    val scope: String,
    val lowerAltitude: String?,
    val upperAltitude: String?,
    val startTime: String,
    val endTime: String?,
    val schedule: String?,
    val location: NotamLocation,
    val fullText: String,
    val affectedArea: String?
) {
    fun toObservation(): Observation {
        val eventTime = Instant.parse(startTime)
        val now = Instant.now()
        // Approximate airport location
        val geo = Wgs84Point(location.latitude, location.longitude, 0.0)
        val h3Cell = H3.latLonToCell(geo.latitude, geo.longitude, 7)
        
        val variableId = when (type) {
            "TFR" -> "tfr"
            "AIRSPACE" -> "airspace-restriction"
            else -> "notam"
        }
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "faa-notam",
            providerRecordId = Some(notamId),
            provenance = Provenance(
                sourceId = "faa-notam",
                providerId = "faa",
                datasetId = "notam-search",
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
                tag = LicenseTag.PUBLIC_DOMAIN,
                attributionText = Some("NOTAM data from FAA"),
                licenseUrl = Some("https://notams.aim.faa.gov"),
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
            uncertainty = Uncertainty.Radius(meters = 5000.0), // Airport/FIR level
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = "enum",
            variableId = Some(variableId),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "series" to kotlinx.serialization.json.JsonPrimitive(series),
                    "number" to kotlinx.serialization.json.JsonPrimitive(number),
                    "type" to kotlinx.serialization.json.JsonPrimitive(type),
                    "status" to kotlinx.serialization.json.JsonPrimitive(status),
                    "condition" to kotlinx.serialization.json.JsonPrimitive(condition),
                    "traffic" to kotlinx.serialization.json.JsonPrimitive(traffic),
                    "purpose" to kotlinx.serialization.json.JsonPrimitive(purpose),
                    "scope" to kotlinx.serialization.json.JsonPrimitive(scope),
                    "lowerAltitude" to lowerAltitude?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "upperAltitude" to upperAltitude?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "endTime" to endTime?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "schedule" to schedule?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "fullText" to kotlinx.serialization.json.JsonPrimitive(fullText)
                )
            )),
            confidence = 95
        )
    }
}

@Serializable
data class NotamLocation(
    val latitude: Double,
    val longitude: Double,
    val airportName: String?,
    val state: String?,
    val country: String?
)