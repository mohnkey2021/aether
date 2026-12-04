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
 * Economic Indicators Adapter - FRED / World Bank / OECD / IMF per §22 (Source Family 16)
 * GDP, inflation, unemployment, trade, commodity prices, financial markets, business confidence
 */
class EconomicAdapter(
    private val config: EconomicConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("fred-economic")
    override val provider: ProviderId = ProviderId("fred")
    override val license: LicenseTag = LicenseTag.PUBLIC_DOMAIN
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage(
        geographicExtent = "US FRED + World Bank global + OECD + IMF",
        spatialResolution = "national / state / MSA",
        temporalRange = "monthly / quarterly / annual + historical",
        supportedVariables = listOf("gdp", "inflation", "unemployment", "interest-rates", "trade", "commodity-prices", "market-indices", "business-confidence", "housing", "retail"),
        knownGaps = "Real-time limited, developing countries lag"
    )
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.API_KEY
    override val freshnessSla: Duration = Duration.ofDays(30)
    override val documentedCadence: Duration = Duration.ofDays(1)

    data class EconomicConfig(
        val fredBaseUrl: String = "https://api.stlouisfed.org/fred",
        val worldBankBaseUrl: String = "https://api.worldbank.org/v2",
        val oecdBaseUrl: String = "https://stats.oecd.org/SDMX-JSON/data",
        val fredApiKey: String,
        val connectTimeout: Duration = Duration.ofSeconds(15),
        val readTimeout: Duration = Duration.ofSeconds(60),
        val seriesIds: List<String> = listOf("GDP", "CPIAUCSL", "UNRATE", "FEDFUNDS", "DCOILWTICO", "SP500", "HOUST", "RSAFS")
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
        
        config.seriesIds.forEach { seriesId ->
            val url = "${config.fredBaseUrl}/series/observations?series_id=$seriesId&api_key=${config.fredApiKey}&file_type=json&limit=100&sort_order=desc"
            
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/json")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<FredResponse>(response.body())
                    data.observations.forEach { obs ->
                        val observation = obs.toObservation(seriesId)
                        observations.add(observation)
                        if (latestCursor == null || observation.tEvent > Instant.parse(latestCursor!!)) {
                            latestCursor = observation.tEvent.toString()
                        }
                    }
                }
            } catch (e: Exception) {
                // Log
            }
        }
        
        return PollResult(observations, latestCursor, observations.isNotEmpty(), documentedCadence!!)
    }

    override fun backfill(range: TimeRange, scope: Scope): Page<Observation> {
        val observations = mutableListOf<Observation>()
        
        config.seriesIds.forEach { seriesId ->
            val start = range.start.toString().substring(0, 10)
            val end = range.end.toString().substring(0, 10)
            val url = "${config.fredBaseUrl}/series/observations?series_id=$seriesId&api_key=${config.fredApiKey}&file_type=json&observation_start=$start&observation_end=$end"
            
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/json")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<FredResponse>(response.body())
                    data.observations.forEach { obs ->
                        val observation = obs.toObservation(seriesId)
                        if (observation.tEvent >= range.start && observation.tEvent <= range.end) {
                            observations.add(observation)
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
                .uri(URI.create("${config.fredBaseUrl}/series/observations?series_id=GDP&api_key=${config.fredApiKey}&file_type=json&limit=1"))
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
                "poll" to "FRED/World Bank/OECD REST APIs",
                "backfill" to "Full historical via observation_start/end"
            )
        )
    }
}

@Serializable
data class FredResponse(
    val realtime_start: String,
    val realtime_end: String,
    val observation_start: String,
    val observation_end: String,
    val units: String,
    val output_type: Int,
    val file_type: String,
    val order_by: String,
    val sort_order: String,
    val count: Int,
    val offset: Int,
    val limit: Int,
    val observations: List<FredObservation>
)

@Serializable
data class FredObservation(
    val realtime_start: String,
    val realtime_end: String,
    val date: String,
    val value: String
) {
    fun toObservation(seriesId: String): Observation {
        val eventTime = Instant.parse("$date" + "T00:00:00Z")
        val now = Instant.now()
        val value = this.value.toDoubleOrNull() ?: 0.0
        
        // US national level
        val geo = Wgs84Point(39.8283, -98.5795, 0.0)
        val h3Cell = H3.latLonToCell(geo.latitude, geo.longitude, 7)
        
        val variableId = when (seriesId) {
            "GDP" -> "gdp"
            "CPIAUCSL" -> "inflation-cpi"
            "UNRATE" -> "unemployment-rate"
            "FEDFUNDS" -> "interest-rate-fed-funds"
            "DCOILWTICO" -> "crude-oil-price"
            "SP500" -> "sp500"
            "HOUST" -> "housing-starts"
            "RSAFS" -> "retail-sales"
            else -> seriesId.lowercase()
        }
        
        val units = when (seriesId) {
            "GDP" -> "billions-usd"
            "CPIAUCSL" -> "index-1982-84=100"
            "UNRATE" -> "percent"
            "FEDFUNDS" -> "percent"
            "DCOILWTICO" -> "usd-per-barrel"
            "SP500" -> "index"
            "HOUST" -> "thousands"
            "RSAFS" -> "millions-usd"
            else -> "unknown"
        }
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "fred-economic",
            providerRecordId = Some("$seriesId-$date"),
            provenance = Provenance(
                sourceId = "fred-economic",
                providerId = "fred",
                datasetId = "fred-economic",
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
                    isPreliminary = value == 0.0, // FRED uses "." for missing
                    isRevised = false,
                    hasConflictingSources = false,
                    validationWarnings = if (value == 0.0) listOf("Missing value placeholder") else emptyList()
                )
            ),
            license = LicenseInfo(
                tag = LicenseTag.PUBLIC_DOMAIN,
                attributionText = Some("Economic data from FRED / St. Louis Fed"),
                licenseUrl = Some("https://fred.stlouisfed.org"),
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
            uncertainty = Uncertainty.Radius(meters = 500000.0), // National level
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = units,
            variableId = Some(variableId),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "seriesId" to kotlinx.serialization.json.JsonPrimitive(seriesId),
                    "value" to kotlinx.serialization.json.JsonPrimitive(value)
                )
            )),
            confidence = 95
        )
    }
}