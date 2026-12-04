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
 * Marine/Ocean Adapter - NOAA ERDDAP / Copernicus Marine / Argo per §22 (Source Family 9)
 * Sea surface temperature, currents, waves, salinity, chlorophyll, sea ice, Argo floats
 */
class MarineAdapter(
    private val config: MarineConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("noaa-marine")
    override val provider: ProviderId = ProviderId("noaa")
    override val license: LicenseTag = LicenseTag.PUBLIC_DOMAIN
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage.global()
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.ANONYMOUS
    override val freshnessSla: Duration = Duration.ofHours(6)
    override val documentedCadence: Duration = Duration.ofHours(1)

    data class MarineConfig(
        val erddapBaseUrl: String = "https://coastwatch.pfeg.noaa.gov/erddap",
        val copernicusBaseUrl: String = "https://marine.copernicus.eu",
        val connectTimeout: Duration = Duration.ofSeconds(30),
        val readTimeout: Duration = Duration.ofSeconds(120),
        val datasets: List<String> = listOf("sst", "currents", "waves", "chlorophyll", "salinity", "seaice"),
        val bbox: String = "-180,-90,180,90"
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
        
        // ERDDAP tabledap for near-realtime data
        config.datasets.forEach { dataset ->
            val url = "${config.erddapBaseUrl}/tabledap/${dataset}Latest.json?latitude,longitude,time,${dataset}&time>=${Instant.now().minus(1, kotlinx.datetime.DateTimeUnit.DAY).toString().substring(0,19)}&orderByMax(\"time\")&bbox=${config.bbox}"
            
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/json")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<ErddapResponse>(response.body())
                    data.table.rows.forEach { row ->
                        val obs = row.toObservation(dataset)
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
        
        config.datasets.forEach { dataset ->
            val start = range.start.toString().substring(0, 19)
            val end = range.end.toString().substring(0, 19)
            val url = "${config.erddapBaseUrl}/tabledap/${dataset}.json?latitude,longitude,time,${dataset}&time>=$start&time<=$end&bbox=${config.bbox}"
            
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/json")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<ErddapResponse>(response.body())
                    data.table.rows.forEach { row ->
                        val obs = row.toObservation(dataset)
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
                .uri(URI.create("${config.erddapBaseUrl}/info/index.json"))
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
                "poll" to "ERDDAP tabledap JSON with bbox/time filters",
                "backfill" to "Historical gridded/tabular data via ERDDAP"
            )
        )
    }
}

@Serializable
data class ErddapResponse(
    val table: ErddapTable
)

@Serializable
data class ErddapTable(
    val columnNames: List<String>,
    val columnTypes: List<String>,
    val columnUnits: List<String>,
    val rows: List<ErddapRow>
)

@Serializable
data class ErddapRow(
    val values: List<Any?>
) {
    fun toObservation(dataset: String): Observation {
        // Find indices
        val latIdx = 0 // latitude
        val lonIdx = 1 // longitude
        val timeIdx = 2 // time
        val valIdx = 3 // value
        
        val latitude = values[latIdx] as Double
        val longitude = values[lonIdx] as Double
        val timeStr = values[timeIdx] as String
        val value = values[valIdx] as Double
        
        val eventTime = Instant.parse(timeStr)
        val now = Instant.now()
        val geo = Wgs84Point(latitude, longitude, 0.0)
        val h3Cell = H3.latLonToCell(latitude, longitude, 7)
        
        val (variableId, units) = when (dataset) {
            "sst" -> "sea-surface-temperature" to "celsius"
            "currents" -> "ocean-currents" to "m/s"
            "waves" -> "wave-height" to "m"
            "chlorophyll" -> "chlorophyll-a" to "mg/m3"
            "salinity" -> "salinity" to "PSU"
            "seaice" -> "sea-ice-concentration" to "percent"
            else -> dataset to "unknown"
        }
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "noaa-marine",
            providerRecordId = Some("${latitude},${longitude},${timeStr}"),
            provenance = Provenance(
                sourceId = "noaa-marine",
                providerId = "noaa",
                datasetId = "erddap-$dataset",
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
                attributionText = Some("Marine data from NOAA ERDDAP"),
                licenseUrl = Some("https://coastwatch.pfeg.noaa.gov/erddap"),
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
            uncertainty = Uncertainty.Radius(meters = 5000.0), // Grid cell resolution
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = units,
            variableId = Some(variableId),
            payload = None,
            confidence = 90
        )
    }
}