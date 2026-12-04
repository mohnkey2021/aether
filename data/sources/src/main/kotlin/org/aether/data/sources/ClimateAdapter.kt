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
 * Climate/Drought Adapter - NOAA NCEI / Copernicus C3S per §22 (Source Family 5)
 * Climate normals, anomalies, drought indices (SPI, SPEI), snowpack, soil moisture
 */
class ClimateAdapter(
    private val config: ClimateConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("noaa-climate")
    override val provider: ProviderId = ProviderId("noaa")
    override val license: LicenseTag = LicenseTag.PUBLIC_DOMAIN
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage.global()
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.ANONYMOUS
    override val freshnessSla: Duration = Duration.ofDays(7)
    override val documentedCadence: Duration = Duration.ofHours(24)

    data class ClimateConfig(
        val baseUrl: String = "https://www.ncei.noaa.gov/access/services/data/v1",
        val connectTimeout: Duration = Duration.ofSeconds(30),
        val readTimeout: Duration = Duration.ofSeconds(120),
        val datasets: List<String> = listOf("daily-summaries", "monthly-summaries", "normals"),
        val dataTypes: List<String> = listOf("PRCP", "TMAX", "TMIN", "TAVG", "SNOW", "SNWD", "PDSI", "SPEI", "SPI")
    )

    private val httpClient = HttpClient.newBuilder()
        .connectTimeout(config.connectTimeout)
        .build()
    private val json = Json { ignoreUnknownKeys = true }
    private val scope = CoroutineScope(Executors.newSingleThreadExecutor().asCoroutineDispatcher())

    override fun stream(scope: Scope): Flow<Observation> = channelFlow {
        // Climate data doesn't stream; periodic polling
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
        
        // Query latest climate data for stations in scope
        config.dataTypes.forEach { dataType ->
            val url = "${config.baseUrl}?dataset=daily-summaries&dataTypes=$dataType&bbox=${scope.boundingPolygon?.let { "${it.vertices.minByOrNull { it.longitude }?.longitude},${it.vertices.minByOrNull { it.latitude }?.latitude},${it.vertices.maxByOrNull { it.longitude }?.longitude},${it.vertices.maxByOrNull { it.latitude }?.latitude}" } ?: "-180,-90,180,90"}&startDate=${Instant.now().minus(1, kotlinx.datetime.DateTimeUnit.DAY).toString().substring(0,10)}&endDate=${Instant.now().toString().substring(0,10)}&format=json&units=metric&limit=1000"
            
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/json")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<List<NceiRecord>>(response.body())
                    data.forEach { record ->
                        val obs = record.toObservation(dataType)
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
        
        config.dataTypes.forEach { dataType ->
            val start = range.start.toString().substring(0, 10)
            val end = range.end.toString().substring(0, 10)
            val url = "${config.baseUrl}?dataset=daily-summaries&dataTypes=$dataType&bbox=${scope.boundingPolygon?.let { "${it.vertices.minByOrNull { it.longitude }?.longitude},${it.vertices.minByOrNull { it.latitude }?.latitude},${it.vertices.maxByOrNull { it.longitude }?.longitude},${it.vertices.maxByOrNull { it.latitude }?.latitude}" } ?: "-180,-90,180,90"}&startDate=$start&endDate=$end&format=json&units=metric&limit=10000"
            
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/json")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<List<NceiRecord>>(response.body())
                    data.forEach { record ->
                        val obs = record.toObservation(dataType)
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
                .uri(URI.create("${config.baseUrl}?dataset=daily-summaries&dataTypes=PRCP&limit=1"))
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
                "poll" to "NCEI REST API with bbox/date filters",
                "backfill" to "Historical climate data via date range"
            )
        )
    }
}

// NCEI Response types
@Serializable
data class NceiRecord(
    val date: String, // YYYY-MM-DD
    val station: String,
    val latitude: Double,
    val longitude: Double,
    val elevation: Double?,
    val value: Double,
    val attributes: String?,
    val datatype: String
) {
    fun toObservation(dataType: String): Observation {
        val eventTime = Instant.parse("$dateT00:00:00Z")
        val now = Instant.now()
        val geo = Wgs84Point(latitude, longitude, elevation ?: 0.0)
        val h3Cell = H3.latLonToCell(latitude, longitude, 7)
        
        val units = when (datatype) {
            "PRCP", "SNOW", "SNWD" -> "mm"
            "TMAX", "TMIN", "TAVG" -> "celsius"
            "PDSI", "SPEI", "SPI" -> "index"
            else -> "unknown"
        }
        
        val variableId = when (datatype) {
            "PRCP" -> "precipitation"
            "TMAX" -> "max-temperature"
            "TMIN" -> "min-temperature"
            "TAVG" -> "avg-temperature"
            "SNOW" -> "snowfall"
            "SNWD" -> "snow-depth"
            "PDSI" -> "palmer-drought-index"
            "SPEI" -> "standardized-precip-evap-index"
            "SPI" -> "standardized-precip-index"
            else -> datatype.lowercase()
        }
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "noaa-climate",
            providerRecordId = Some("$station-$datatype-$date"),
            provenance = Provenance(
                sourceId = "noaa-climate",
                providerId = "noaa",
                datasetId = "ncei-climate",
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
                attributionText = Some("Climate data from NOAA NCEI"),
                licenseUrl = Some("https://www.ncei.noaa.gov"),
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
            uncertainty = Uncertainty.Radius(meters = 5000.0), // Station location accuracy
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = units,
            variableId = Some(variableId),
            payload = None,
            confidence = 95
        )
    }
}