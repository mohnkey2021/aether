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
 * Weather Adapter - NOAA NWS / ECCC MSC per §6, §22 (Source Families 1, 2, 3)
 * Observations, forecasts, alerts via REST API
 */
class WeatherAdapter(
    private val config: WeatherConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("noaa-weather")
    override val provider: ProviderId = ProviderId("noaa")
    override val license: LicenseTag = LicenseTag.PUBLIC_DOMAIN
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage(
        geographicExtent = "US + territories",
        spatialResolution = "variable",
        temporalRange = "realtime + forecast",
        supportedVariables = listOf("temperature", "humidity", "wind", "precipitation", "pressure", "visibility"),
        knownGaps = "Non-US territories limited"
    )
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.STREAM, SourceCapability.BACKFILL, SourceCapability.HEALTH)
    override val authMode: AuthMode = AuthMode.ANONYMOUS
    override val freshnessSla: Duration = Duration.ofMinutes(15)
    override val documentedCadence: Duration = Duration.ofMinutes(5)

    data class WeatherConfig(
        val baseUrl: String = "https://api.weather.gov",
        val userAgent: String = "AETHER/0.1 (contact@example.com)",
        val connectTimeout: Duration = Duration.ofSeconds(10),
        val readTimeout: Duration = Duration.ofSeconds(30),
        val stationsCacheTtl: Duration = Duration.ofHours(24)
    )

    private val httpClient = HttpClient.newBuilder()
        .connectTimeout(config.connectTimeout)
        .build()
    private val json = Json { ignoreUnknownKeys = true }
    private val scope = CoroutineScope(Executors.newSingleThreadExecutor().asCoroutineDispatcher())
    private var stationsCache: Map<String, Station>? = null
    private var stationsCacheTime: Instant? = null

    override fun stream(scope: Scope): Flow<Observation> = channelFlow {
        // NWS supports WebSocket for alerts; observations via polling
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
        
        // Get nearby stations
        val stations = getNearbyStations(scope.centerLat, scope.centerLon, scope.radiusKm)
        
        stations.forEach { station ->
            val url = "${config.baseUrl}/stations/${station.id}/observations/latest"
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/geo+json")
                .header("User-Agent", config.userAgent)
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<NwsObservationResponse>(response.body())
                    val obs = data.toObservation(station)
                    observations.add(obs)
                    if (latestCursor == null || obs.tEvent > Instant.parse(latestCursor!!)) {
                        latestCursor = obs.tEvent.toString()
                    }
                }
            } catch (e: Exception) {
                // Log, continue
            }
        }
        
        return PollResult(observations, latestCursor, observations.isNotEmpty(), documentedCadence!!)
    }

    override fun backfill(range: TimeRange, scope: Scope): Page<Observation> {
        val observations = mutableListOf<Observation>()
        val stations = getNearbyStations(scope.centerLat, scope.centerLon, scope.radiusKm)
        
        stations.forEach { station ->
            val start = range.start.toString().substring(0, 19).replace("T", "%20")
            val end = range.end.toString().substring(0, 19).replace("T", "%20")
            val url = "${config.baseUrl}/stations/${station.id}/observations?start=$start&end=$end"
            
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/geo+json")
                .header("User-Agent", config.userAgent)
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<NwsObservationCollection>(response.body())
                    data.features.forEach { feature ->
                        val obs = feature.toObservation(station)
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
                .uri(URI.create("${config.baseUrl}/"))
                .header("User-Agent", config.userAgent)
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
                "poll" to "Station observations via REST",
                "stream" to "WebSocket for alerts (separate endpoint)",
                "backfill" to "Historical observations via time range",
                "health" to "Root endpoint availability"
            )
        )
    }

    private fun getNearbyStations(lat: Double, lon: Double, radiusKm: Double): List<Station> {
        // Check cache
        val now = Instant.now()
        if (stationsCache != null && stationsCacheTime != null && 
            now.minus(stationsCacheTime!!).toDuration() < config.stationsCacheTtl) {
            return stationsCache!!.values.filter { 
                H3.distance(H3.latLonToCell(lat, lon, 7), H3.latLonToCell(it.latitude, it.longitude, 7)) * 1.2 <= radiusKm 
            }.toList()
        }
        
        // Fetch stations
        val url = "${config.baseUrl}/points/${lat},${lon}/stations"
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/geo+json")
            .header("User-Agent", config.userAgent)
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<NwsStationsResponse>(response.body())
                val stations = data.features.map { it.toStation() }.toMap()
                stationsCache = stations
                stationsCacheTime = now
                return stations.values.filter { 
                    H3.distance(H3.latLonToCell(lat, lon, 7), H3.latLonToCell(it.latitude, it.longitude, 7)) * 1.2 <= radiusKm 
                }.toList()
            }
        } catch (e: Exception) {
            // Return empty
        }
        return emptyList()
    }
}

// NWS Response types
@Serializable
data class NwsObservationResponse(
    val id: String,
    val type: String,
    val geometry: NwsGeometry?,
    val properties: NwsObservationProperties
) {
    fun toObservation(station: Station): Observation {
        val props = properties
        val eventTime = Instant.parse(props.timestamp)
        val now = Instant.now()
        
        val geo = if (geometry != null) {
            Wgs84Point(geometry.coordinates[1], geometry.coordinates[0], geometry.coordinates[2] ?: 0.0)
        } else {
            Wgs84Point(station.latitude, station.longitude, station.elevation?.toDouble() ?: 0.0)
        }
        
        val h3Cell = H3.latLonToCell(geo.latitude, geo.longitude, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "noaa-weather",
            providerRecordId = Some("${station.id}-${props.timestamp}"),
            provenance = Provenance(
                sourceId = "noaa-weather",
                providerId = "noaa",
                datasetId = "nws-observations",
                adapterVersion = "1.0",
                retrievalCursor = Some(props.timestamp),
                tObserved = now,
                tIngested = now,
                tPublished = Some(eventTime),
                tEvent = eventTime,
                tProcessed = None,
                transformationLineage = None,
                sourceVersion = "1.0",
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
                attributionText = Some("Weather data from NOAA NWS"),
                licenseUrl = Some("https://www.weather.gov"),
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
            units = "SI",
            variableId = Some("weather-observation"),
            payload = None,
            confidence = 90
        )
    }
}

@Serializable
data class NwsObservationProperties(
    val timestamp: String,
    val temperature: NwsValue?,
    val windSpeed: NwsValue?,
    val windDirection: NwsValue?,
    val windGust: NwsValue?,
    val barometricPressure: NwsValue?,
    val relativeHumidity: NwsValue?,
    val dewpoint: NwsValue?,
    val visibility: NwsValue?,
    val textDescription: String?,
    val icon: String?,
    val presentWeather: List<NwsPresentWeather>?
)

@Serializable
data class NwsValue(
    val unitCode: String,
    val value: Double?,
    val qualityControl: String?
)

@Serializable
data class NwsPresentWeather(
    val weather: String,
    val intensity: String?,
    val modifier: String?,
    val coverage: String?
)

@Serializable
data class NwsGeometry(
    val type: String,
    val coordinates: List<Double>
)

@Serializable
data class NwsObservationCollection(
    val type: String,
    val features: List<NwsObservationFeature>
)

@Serializable
data class NwsObservationFeature(
    val id: String,
    val type: String,
    val geometry: NwsGeometry?,
    val properties: NwsObservationProperties
) {
    fun toObservation(station: Station): Observation {
        val response = NwsObservationResponse(id, type, geometry, properties)
        return response.toObservation(station)
    }
}

@Serializable
data class NwsStationsResponse(
    val type: String,
    val features: List<NwsStationFeature>
)

@Serializable
data class NwsStationFeature(
    val id: String,
    val type: String,
    val geometry: NwsGeometry,
    val properties: NwsStationProperties
) {
    fun toStation(): Station {
        return Station(
            id = properties.stationIdentifier,
            name = properties.name,
            latitude = geometry.coordinates[1],
            longitude = geometry.coordinates[0],
            elevation = geometry.coordinates[2]?.toFloat(),
            state = properties.state,
            county = properties.county
        )
    }
}

@Serializable
data class NwsStationProperties(
    val stationIdentifier: String,
    val name: String,
    val state: String?,
    val county: String?,
    val timeZone: String?
)

data class Station(
    val id: String,
    val name: String,
    val latitude: Double,
    val longitude: Double,
    val elevation: Float?,
    val state: String?,
    val county: String?
)