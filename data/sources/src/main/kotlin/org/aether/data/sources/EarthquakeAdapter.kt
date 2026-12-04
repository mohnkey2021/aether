package org.aether.data.sources

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.datetime.Instant
import kotlinx.serialization.Serializable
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
 * Earthquake Adapter - USGS FDSN / EMSC per §6, §22 (Source Family 6)
 * Real-time GeoJSON feed, event details on demand
 */
class EarthquakeAdapter(
    private val config: EarthquakeConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("usgs-earthquakes")
    override val provider: ProviderId = ProviderId("usgs")
    override val license: LicenseTag = LicenseTag.PUBLIC_DOMAIN
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage.global()
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.BACKFILL, SourceCapability.HEALTH)
    override val authMode: AuthMode = AuthMode.ANONYMOUS
    override val freshnessSla: Duration = Duration.ofMinutes(5)
    override val documentedCadence: Duration = Duration.ofMinutes(1)

    data class EarthquakeConfig(
        val baseUrl: String = "https://earthquake.usgs.gov/fdsnws/event/1",
        val connectTimeout: Duration = Duration.ofSeconds(10),
        val readTimeout: Duration = Duration.ofSeconds(30),
        val minMagnitude: Double = 2.5,
        val maxResults: Int = 1000
    )

    private val httpClient = HttpClient.newBuilder()
        .connectTimeout(config.connectTimeout)
        .build()
    private val json = Json { ignoreUnknownKeys = true }
    private val scope = CoroutineScope(Executors.newSingleThreadExecutor().asCoroutineDispatcher())

    override fun stream(scope: Scope): Flow<Observation> = channelFlow {
        // USGS doesn't have true streaming; use frequent polling
        var lastEventId: String? = null
        while (true) {
            val result = poll(scope, lastEventId)
            result.observations.forEach { obs ->
                if (obs.providerRecordId != lastEventId) {
                    trySend(obs)
                    lastEventId = obs.providerRecordId
                }
            }
            Thread.sleep(config.documentedCadence.toMillis())
        }
    }.flowOn(scope.coroutineContext)

    override fun poll(scope: Scope, cursor: String?): PollResult {
        val url = "${config.baseUrl}/query?format=geojson&minmagnitude=${config.minMagnitude}&limit=${config.maxResults}&orderby=time"
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/geo+json")
            .GET()
            .build()
        
        val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
        
        return if (response.statusCode() == 200) {
            val data = json.decodeFromString<UsgsGeojsonResponse>(response.body())
            val observations = data.features.map { it.toObservation() }
            val nextCursor = data.features.firstOrNull()?.properties?.id
            PollResult(observations, nextCursor, true, documentedCadence!!)
        } else {
            PollResult(emptyList(), cursor, false, documentedCadence!!)
        }
    }

    override fun backfill(range: TimeRange, scope: Scope): Page<Observation> {
        val start = range.start.toString().substring(0, 19).replace("T", "%20")
        val end = range.end.toString().substring(0, 19).replace("T", "%20")
        val url = "${config.baseUrl}/query?format=geojson&starttime=$start&endtime=$end&minmagnitude=${config.minMagnitude}&limit=${config.maxResults}&orderby=time"
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/geo+json")
            .GET()
            .build()
        
        val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
        
        return if (response.statusCode() == 200) {
            val data = json.decodeFromString<UsgsGeojsonResponse>(response.body())
            Page(data.features.map { it.toObservation() }, data.features.lastOrNull()?.properties?.id, false, data.features.size.toLong())
        } else {
            Page(emptyList(), null, false, 0)
        }
    }

    override fun health(): SourceHealth {
        try {
            val request = HttpRequest.newBuilder()
                .uri(URI.create("${config.baseUrl}/application.wadl"))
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
                "poll" to "GeoJSON query with time/magnitude filters",
                "backfill" to "Historical range queries via FDSN",
                "health" to "WADL endpoint availability"
            )
        )
    }
}

// USGS GeoJSON response types
@Serializable
data class UsgsGeojsonResponse(
    val type: String,
    val metadata: UsgsMetadata,
    val features: List<UsgsFeature>
)

@Serializable
data class UsgsMetadata(
    val generated: Long,
    val url: String,
    val title: String,
    val status: Int,
    val api: String,
    val count: Int
)

@Serializable
data class UsgsFeature(
    val type: String,
    val properties: UsgsProperties,
    val geometry: UsgsGeometry
) {
    fun toObservation(): Observation {
        val props = properties
        val geom = geometry
        val eventTime = Instant.ofEpochMilli(props.time)
        val now = Instant.now()
        val geo = Wgs84Point(geom.coordinates[1], geom.coordinates[0], geom.coordinates[2] / 1000.0) // km to m
        val h3Cell = H3.latLonToCell(geo.latitude, geo.longitude, 7)
        
        val uncertaintyKm = when {
            props.mag >= 7.0 -> 50.0
            props.mag >= 6.0 -> 20.0
            props.mag >= 5.0 -> 10.0
            props.mag >= 4.0 -> 5.0
            else -> 2.0
        }
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "usgs-earthquakes",
            providerRecordId = Some(props.id),
            provenance = Provenance(
                sourceId = "usgs-earthquakes",
                providerId = "usgs",
                datasetId = "earthquakes-realtime",
                adapterVersion = "1.0",
                retrievalCursor = Some(props.id),
                tObserved = now,
                tIngested = now,
                tPublished = Some(eventTime),
                tEvent = eventTime,
                tProcessed = None,
                transformationLineage = None,
                sourceVersion = "1.0",
                quality = QualityFlags(
                    quality = if (props.status == "reviewed") ObservationQuality.HIGH else ObservationQuality.MEDIUM,
                    isPreliminary = props.status != "reviewed",
                    isRevised = props.updated != null && props.updated > props.time,
                    hasConflictingSources = false,
                    validationWarnings = emptyList()
                )
            ),
            license = LicenseInfo(
                tag = LicenseTag.PUBLIC_DOMAIN,
                attributionText = Some("Data from USGS Earthquake Hazards Program"),
                licenseUrl = Some("https://earthquake.usgs.gov"),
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
            uncertainty = Uncertainty.Radius(meters = uncertaintyKm * 1000),
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = "SI",
            variableId = Some("earthquake"),
            payload = None,
            confidence = if (props.status == "reviewed") 95 else 70
        )
    }
}

@Serializable
data class UsgsProperties(
    val mag: Double,
    val place: String,
    val time: Long,
    val updated: Long?,
    val tz: Int?,
    val url: String,
    val detail: String,
    val felt: Int?,
    val cdi: Double?,
    val mmi: Double?,
    val alert: String?,
    val status: String, // "automatic", "reviewed"
    val tsunami: Int,
    val sig: Int,
    val net: String,
    val code: String,
    val ids: String,
    val sources: String,
    val types: String,
    val nst: Int?,
    val dmin: Double?,
    val rms: Double,
    val gap: Double?,
    val magType: String,
    val type: String,
    val title: String,
    val id: String
)

@Serializable
data class UsgsGeometry(
    val type: String,
    val coordinates: List<Double> // [longitude, latitude, depth_km]
)