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
 * Air Quality Adapter - OpenAQ / ECCC / AirNow per §22 (Source Family 3)
 * PM2.5, PM10, O3, NO2, SO2, CO, AQHI
 */
class AirQualityAdapter(
    private val config: AirQualityConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("openaq-airquality")
    override val provider: ProviderId = ProviderId("openaq")
    override val license: LicenseTag = LicenseTag.CC_BY_4_0
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage.global()
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.ANONYMOUS
    override val freshnessSla: Duration = Duration.ofHours(1)
    override val documentedCadence: Duration = Duration.ofMinutes(30)

    data class AirQualityConfig(
        val baseUrl: String = "https://api.openaq.org/v2",
        val connectTimeout: Duration = Duration.ofSeconds(15),
        val readTimeout: Duration = Duration.ofSeconds(60),
        val parameters: List<String> = listOf("pm25", "pm10", "o3", "no2", "so2", "co"),
        val limit: Int = 10000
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
        
        config.parameters.forEach { parameter ->
            val url = "${config.baseUrl}/measurements?parameter=$parameter&limit=${config.limit}&order_by=datetime&sort=desc"
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/json")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<OpenAqResponse>(response.body())
                    data.results.forEach { result ->
                        val obs = result.toObservation(parameter)
                        observations.add(obs)
                        if (latestCursor == null || obs.tEvent > Instant.parse(latestCursor!!)) {
                            latestCursor = obs.tEvent.toString()
                        }
                    }
                }
            } catch (e: Exception) {
                // Log error
            }
        }
        
        return PollResult(observations, latestCursor, observations.isNotEmpty(), documentedCadence!!)
    }

    override fun backfill(range: TimeRange, scope: Scope): Page<Observation> {
        val observations = mutableListOf<Observation>()
        
        config.parameters.forEach { parameter ->
            val dateFrom = range.start.toString().substring(0, 19)
            val dateTo = range.end.toString().substring(0, 19)
            val url = "${config.baseUrl}/measurements?parameter=$parameter&date_from=$dateFrom&date_to=$dateTo&limit=${config.limit}"
            
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/json")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<OpenAqResponse>(response.body())
                    data.results.forEach { result ->
                        val obs = result.toObservation(parameter)
                        if (obs.tEvent >= range.start && obs.tEvent <= range.end) {
                            observations.add(obs)
                        }
                    }
                }
            } catch (e: Exception) {
                // Log
            }
        }
        
        return Page(observations, observations.lastOrNull()?.providerRecordId, false, observations.size.toLong())
    }

    override fun health(): SourceHealth {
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
                "poll" to "REST API with parameter/date filters",
                "backfill" to "Historical measurements via date range"
            )
        )
    }
}

// OpenAQ Response types
@Serializable
data class OpenAqResponse(
    val meta: OpenAqMeta,
    val results: List<OpenAqResult>
)

@Serializable
data class OpenAqMeta(
    val name: String,
    val license: String,
    val website: String,
    val page: Int,
    val limit: Int,
    val found: Int
)

@Serializable
data class OpenAqResult(
    val location: String,
    val city: String?,
    val country: String,
    val coordinates: OpenAqCoordinates,
    val parameter: String,
    val value: Double,
    val unit: String,
    val averagingPeriod: OpenAqAveragingPeriod?,
    val date: OpenAqDate,
    val attribution: List<String>?
) {
    fun toObservation(requestedParameter: String): Observation {
        val eventTime = Instant.parse(date.utc)
        val now = Instant.now()
        val geo = Wgs84Point(coordinates.latitude, coordinates.longitude, 0.0)
        val h3Cell = H3.latLonToCell(geo.latitude, geo.longitude, 7)
        
        val quality = when {
            parameter == "pm25" && value <= 12 -> ObservationQuality.HIGH
            parameter == "pm25" && value <= 35 -> ObservationQuality.MEDIUM
            parameter == "pm10" && value <= 54 -> ObservationQuality.HIGH
            parameter == "o3" && value <= 54 -> ObservationQuality.HIGH
            else -> ObservationQuality.MEDIUM
        }
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "openaq-airquality",
            providerRecordId = Some("$location-$parameter-${date.utc}"),
            provenance = Provenance(
                sourceId = "openaq-airquality",
                providerId = "openaq",
                datasetId = "airquality-measurements",
                adapterVersion = "1.0",
                retrievalCursor = Some(eventTime.toString()),
                tObserved = now,
                tIngested = now,
                tPublished = Some(eventTime),
                tEvent = eventTime,
                tProcessed = None,
                transformationLineage = None,
                sourceVersion = "2",
                quality = QualityFlags(
                    quality = quality,
                    isPreliminary = false,
                    isRevised = false,
                    hasConflictingSources = false,
                    validationWarnings = emptyList()
                )
            ),
            license = LicenseInfo(
                tag = LicenseTag.CC_BY_4_0,
                attributionText = Some("Air quality data from OpenAQ"),
                licenseUrl = Some("https://openaq.org"),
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
            uncertainty = Uncertainty.Radius(meters = 1000.0), // Station location accuracy
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = unit,
            variableId = Some("airquality-$parameter"),
            payload = None,
            confidence = 85
        )
    }
}

@Serializable
data class OpenAqCoordinates(
    val latitude: Double,
    val longitude: Double
)

@Serializable
data class OpenAqAveragingPeriod(
    val unit: String,
    val value: Int
)

@Serializable
data class OpenAqDate(
    val utc: String,
    val local: String
)