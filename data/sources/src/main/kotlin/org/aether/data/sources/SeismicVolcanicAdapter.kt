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
 * Seismic/Volcanic Adapter - USGS Earthquake / EMSC / Volcanic Ash Advisory per §22 (Source Family 7)
 * Earthquake catalog, volcanic eruptions, ash clouds, ground deformation, tsunami warnings
 */
class SeismicVolcanicAdapter(
    private val config: SeismicVolcanicConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("usgs-seismic-volcanic")
    override val provider: ProviderId = ProviderId("usgs")
    override val license: LicenseTag = LicenseTag.PUBLIC_DOMAIN
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage.global()
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.STREAM, SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.ANONYMOUS
    override val freshnessSla: Duration = Duration.ofMinutes(5)
    override val documentedCadence: Duration = Duration.ofMinutes(1)

    data class SeismicVolcanicConfig(
        val earthquakeUrl: String = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson",
        val volcanicUrl: String = "https://volcanoes.usgs.gov/observatories/api/volcanoes",
        val tsunamiUrl: String = "https://www.tsunami.gov/api/feeds/tsunami.json",
        val connectTimeout: Duration = Duration.ofSeconds(15),
        val readTimeout: Duration = Duration.ofSeconds(60),
        val minMagnitude: Double = 2.5
    )

    private val httpClient = HttpClient.newBuilder()
        .connectTimeout(config.connectTimeout)
        .build()
    private val json = Json { ignoreUnknownKeys = true }
    private val scope = CoroutineScope(Executors.newSingleThreadExecutor().asCoroutineDispatcher())

    override fun stream(scope: Scope): Flow<Observation> = channelFlow {
        // USGS provides realtime GeoJSON feeds; no native WebSocket for earthquakes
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
        
        // Earthquakes
        val eqResult = fetchEarthquakes()
        observations.addAll(eqResult)
        
        // Volcanic activity
        val volcanoResult = fetchVolcanoes()
        observations.addAll(volcanoResult)
        
        // Tsunami
        val tsunamiResult = fetchTsunami()
        observations.addAll(tsunamiResult)
        
        if (observations.isNotEmpty()) {
            latestCursor = observations.maxByOrNull { it.tEvent }?.tEvent.toString()
        }
        
        return PollResult(observations, latestCursor, observations.isNotEmpty(), documentedCadence!!)
    }

    override fun backfill(range: TimeRange, scope: Scope): Page<Observation> {
        val observations = mutableListOf<Observation>()
        
        // USGS earthquake catalog historical
        val start = range.start.toString().substring(0, 19).replace("T", "%20")
        val end = range.end.toString().substring(0, 19).replace("T", "%20")
        val url = "https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson&starttime=$start&endtime=$end&minmagnitude=${config.minMagnitude}&limit=10000"
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/geo+json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<GeojsonResponse>(response.body())
                data.features.forEach { feature ->
                    val obs = feature.toEarthquakeObservation()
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
                .uri(URI.create(config.earthquakeUrl))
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
                "stream" to "Polling USGS realtime feeds (no native WebSocket)",
                "poll" to "GeoJSON feeds for eq/volcano/tsunami",
                "backfill" to "FDSNWS event service with date/magnitude filters"
            )
        )
    }
    
    private fun fetchEarthquakes(): List<Observation> {
        val request = HttpRequest.newBuilder()
            .uri(URI.create(config.earthquakeUrl))
            .header("Accept", "application/geo+json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<GeojsonResponse>(response.body())
                return data.features.map { it.toEarthquakeObservation() }
            }
        } catch (e: Exception) {
            // Log
        }
        return emptyList()
    }
    
    private fun fetchVolcanoes(): List<Observation> {
        val request = HttpRequest.newBuilder()
            .uri(URI.create(config.volcanicUrl))
            .header("Accept", "application/json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<List<VolcanoData>>(response.body())
                return data.map { it.toObservation() }
            }
        } catch (e: Exception) {
            // Log
        }
        return emptyList()
    }
    
    private fun fetchTsunami(): List<Observation> {
        val request = HttpRequest.newBuilder()
            .uri(URI.create(config.tsunamiUrl))
            .header("Accept", "application/json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<TsunamiResponse>(response.body())
                return data.features.map { it.toObservation() }
            }
        } catch (e: Exception) {
            // Log
        }
        return emptyList()
    }
}

// GeoJSON types
@Serializable
data class GeojsonResponse(
    val type: String,
    val metadata: GeojsonMetadata,
    val features: List<GeojsonFeature>
)

@Serializable
data class GeojsonMetadata(
    val generated: Long,
    val url: String,
    val title: String,
    val status: Int,
    val api: String,
    val count: Int
)

@Serializable
data class GeojsonFeature(
    val type: String,
    val properties: EarthquakeProperties,
    val geometry: GeojsonGeometry,
    val id: String
) {
    fun toEarthquakeObservation(): Observation {
        val eventTime = Instant.ofEpochMilli(properties.time)
        val now = Instant.now()
        val coords = geometry.coordinates
        val geo = Wgs84Point(coords[1], coords[0], coords[2].toDouble())
        val h3Cell = H3.latLonToCell(geo.latitude, geo.longitude, 7)
        
        val quality = when {
            properties.mag >= 6.0 -> ObservationQuality.HIGH
            properties.mag >= 4.0 -> ObservationQuality.HIGH
            properties.mag >= 2.5 -> ObservationQuality.MEDIUM
            else -> ObservationQuality.LOW
        }
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "usgs-seismic-volcanic",
            providerRecordId = Some(id),
            provenance = Provenance(
                sourceId = "usgs-seismic-volcanic",
                providerId = "usgs",
                datasetId = "earthquake-catalog",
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
                    quality = quality,
                    isPreliminary = properties.status == "automatic",
                    isRevised = properties.status == "reviewed",
                    hasConflictingSources = false,
                    validationWarnings = emptyList()
                )
            ),
            license = LicenseInfo(
                tag = LicenseTag.PUBLIC_DOMAIN,
                attributionText = Some("Earthquake data from USGS"),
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
            uncertainty = Uncertainty.Radius(meters = properties.gap?.toDouble()?.times(1000) ?: 5000.0), // Gap as proxy for location uncertainty
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = "Mw",
            variableId = Some("earthquake-magnitude"),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "depth" to kotlinx.serialization.json.JsonPrimitive(properties.depth),
                    "magType" to kotlinx.serialization.json.JsonPrimitive(properties.magType),
                    "place" to kotlinx.serialization.json.JsonPrimitive(properties.place),
                    "tsunami" to kotlinx.serialization.json.JsonPrimitive(properties.tsunami)
                )
            )),
            confidence = 95
        )
    }
}

@Serializable
data class GeojsonGeometry(
    val type: String,
    val coordinates: List<Double>
)

@Serializable
data class EarthquakeProperties(
    val mag: Double,
    val place: String,
    val time: Long,
    val updated: Long,
    val tz: Int?,
    val url: String,
    val detail: String,
    val felt: Int?,
    val cdi: Double?,
    val mmi: Double?,
    val alert: String?,
    val status: String,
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
    val depth: Double
)

// Volcano types
@Serializable
data class VolcanoData(
    val volcanoNumber: String,
    val volcanoName: String,
    val latitude: Double,
    val longitude: Double,
    val elevation: Int,
    val volcanoType: String,
    val status: String,
    val lastEruption: String?,
    val region: String,
    val country: String
) {
    fun toObservation(): Observation {
        val eventTime = lastEruption?.let { Instant.parse(it) } ?: Instant.now()
        val now = Instant.now()
        val geo = Wgs84Point(latitude, longitude, elevation.toDouble())
        val h3Cell = H3.latLonToCell(latitude, longitude, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "usgs-seismic-volcanic",
            providerRecordId = Some(volcanoNumber),
            provenance = Provenance(
                sourceId = "usgs-seismic-volcanic",
                providerId = "usgs",
                datasetId = "volcano-hazards",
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
                attributionText = Some("Volcano data from USGS"),
                licenseUrl = Some("https://volcanoes.usgs.gov"),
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
            uncertainty = Uncertainty.Radius(meters = 1000.0),
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = "enum",
            variableId = Some("volcano-status"),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "status" to kotlinx.serialization.json.JsonPrimitive(status),
                    "type" to kotlinx.serialization.json.JsonPrimitive(volcanoType),
                    "lastEruption" to lastEruption?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull
                )
            )),
            confidence = 90
        )
    }
}

// Tsunami types
@Serializable
data class TsunamiResponse(
    val type: String,
    val features: List<TsunamiFeature>
)

@Serializable
data class TsunamiFeature(
    val type: String,
    val properties: TsunamiProperties,
    val geometry: GeojsonGeometry
) {
    fun toObservation(): Observation {
        val eventTime = Instant.parse(properties.time)
        val now = Instant.now()
        val coords = geometry.coordinates
        val geo = Wgs84Point(coords[1], coords[0], 0.0)
        val h3Cell = H3.latLonToCell(geo.latitude, geo.longitude, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "usgs-seismic-volcanic",
            providerRecordId = Some(properties.eventId),
            provenance = Provenance(
                sourceId = "usgs-seismic-volcanic",
                providerId = "tsunami.gov",
                datasetId = "tsunami-alerts",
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
                    isPreliminary = true,
                    isRevised = false,
                    hasConflictingSources = false,
                    validationWarnings = emptyList()
                )
            ),
            license = LicenseInfo(
                tag = LicenseTag.PUBLIC_DOMAIN,
                attributionText = Some("Tsunami data from NOAA Tsunami.gov"),
                licenseUrl = Some("https://tsunami.gov"),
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
            uncertainty = Uncertainty.Radius(meters = 10000.0),
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = "enum",
            variableId = Some("tsunami-alert"),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "alertLevel" to kotlinx.serialization.json.JsonPrimitive(properties.alertLevel),
                    "threat" to kotlinx.serialization.json.JsonPrimitive(properties.threat)
                )
            )),
            confidence = 95
        )
    }
}

@Serializable
data class TsunamiProperties(
    val eventId: String,
    val time: String,
    val alertLevel: String,
    val threat: String,
    val magnitude: Double?,
    val location: String
)