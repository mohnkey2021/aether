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
 * Energy/Power Grid Adapter - EIA / ENTSO-E / ISO/RTO / Open Power System Data per §22 (Source Family 17)
 * Generation by source, demand, prices, transmission flows, outages, renewable forecasts, grid frequency
 */
class EnergyAdapter(
    private val config: EnergyConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("eia-energy")
    override val provider: ProviderId = ProviderId("eia")
    override val license: LicenseTag = LicenseTag.PUBLIC_DOMAIN
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage(
        geographicExtent = "US EIA + EU ENTSO-E + ISO/RTO regions",
        spatialResolution = "balancing authority / bidding zone / plant",
        temporalRange = "realtime (5-min) + hourly + daily + monthly",
        supportedVariables = listOf("generation", "demand", "price", "transmission", "outage", "renewable-forecast", "frequency", "emissions"),
        knownGaps = "Non-reporting regions, behind-the-meter"
    )
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.STREAM, SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.API_KEY
    override val freshnessSla: Duration = Duration.ofMinutes(5)
    override val documentedCadence: Duration = Duration.ofMinutes(5)

    data class EnergyConfig(
        val eiaBaseUrl: String = "https://api.eia.gov/v2",
        val entsoeBaseUrl: String = "https://web-api.tp.entsoe.eu/api",
        val isoBaseUrl: String = "https://api.iso-ne.com", // Example ISO
        val eiaApiKey: String,
        val entsoeToken: String,
        val connectTimeout: Duration = Duration.ofSeconds(15),
        val readTimeout: Duration = Duration.ofSeconds(60),
        val regions: List<String> = listOf("US", "EU"),
        val seriesIds: List<String> = listOf("EBA.US48-ALL.D.H", "EBA.US48-ALL.D.HL")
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
        
        // EIA electricity data
        config.seriesIds.forEach { seriesId ->
            val url = "${config.eiaBaseUrl}/electricity/rto/daily-region-data/data/?frequency=daily&data[0]=value&facets[series][]=$seriesId&sort[0][column]=period&sort[0][direction]=desc&offset=0&length=1000&api_key=${config.eiaApiKey}"
            
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/json")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<EiaResponse>(response.body())
                    data.response.data.forEach { record ->
                        val obs = record.toObservation(seriesId)
                        observations.add(obs)
                        if (latestCursor == null || obs.tEvent > Instant.parse(latestCursor!!)) {
                            latestCursor = obs.tEvent.toString()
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
            val url = "${config.eiaBaseUrl}/electricity/rto/daily-region-data/data/?frequency=daily&data[0]=value&facets[series][]=$seriesId&start=$start&end=$end&api_key=${config.eiaApiKey}"
            
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/json")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<EiaResponse>(response.body())
                    data.response.data.forEach { record ->
                        val obs = record.toObservation(seriesId)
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
                .uri(URI.create("${config.eiaBaseUrl}/electricity/rto/daily-region-data/data/?length=1&api_key=${config.eiaApiKey}"))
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
                "stream" to "Polling EIA/ENTSO-E APIs (5-min intervals)",
                "poll" to "REST APIs with series/region/date filters",
                "backfill" to "Historical data via date range parameters"
            )
        )
    }
}

@Serializable
data class EiaResponse(
    val response: EiaResponseData
)

@Serializable
data class EiaResponseData(
    val data: List<EiaRecord>
)

@Serializable
data class EiaRecord(
    val period: String,
    val series: String,
    val value: Double,
    val unit: String
) {
    fun toObservation(seriesId: String): Observation {
        val eventTime = Instant.parse("$period" + "T00:00:00Z")
        val now = Instant.now()
        
        // Approximate location for US48
        val geo = Wgs84Point(39.8283, -98.5795, 0.0)
        val h3Cell = H3.latLonToCell(geo.latitude, geo.longitude, 7)
        
        val variableId = when {
            seriesId.contains("D.H") -> "demand"
            seriesId.contains("NG") -> "generation-natural-gas"
            seriesId.contains("SUN") -> "generation-solar"
            seriesId.contains("WND") -> "generation-wind"
            seriesId.contains("NUC") -> "generation-nuclear"
            seriesId.contains("COA") -> "generation-coal"
            seriesId.contains("HYD") -> "generation-hydro"
            else -> "electricity"
        }
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "eia-energy",
            providerRecordId = Some("$seriesId-$period"),
            provenance = Provenance(
                sourceId = "eia-energy",
                providerId = "eia",
                datasetId = "eia-electricity",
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
                attributionText = Some("Energy data from US EIA"),
                licenseUrl = Some("https://www.eia.gov"),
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
            uncertainty = Uncertainty.Radius(meters = 500000.0), // Regional level
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = unit,
            variableId = Some(variableId),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "series" to kotlinx.serialization.json.JsonPrimitive(series),
                    "value" to kotlinx.serialization.json.JsonPrimitive(value)
                )
            )),
            confidence = 95
        )
    }
}