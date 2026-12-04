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
 * Space Weather Adapter - NOAA SWPC / ESA SSA / ISES per §22 (Source Family 11)
 * Solar flares, CMEs, geomagnetic storms, solar wind, aurora, radio blackouts
 */
class SpaceWeatherAdapter(
    private val config: SpaceWeatherConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("noaa-spaceweather")
    override val provider: ProviderId = ProviderId("noaa")
    override val license: LicenseTag = LicenseTag.PUBLIC_DOMAIN
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage.global()
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.ANONYMOUS
    override val freshnessSla: Duration = Duration.ofMinutes(5)
    override val documentedCadence: Duration = Duration.ofMinutes(5)

    data class SpaceWeatherConfig(
        val swpcBaseUrl: String = "https://services.swpc.noaa.gov/json",
        val connectTimeout: Duration = Duration.ofSeconds(15),
        val readTimeout: Duration = Duration.ofSeconds(60),
        val datasets: List<String> = listOf("solar-flares", "cme", "geomagnetic-storm", "solar-wind", "aurora", "radio-blackout")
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
        
        config.datasets.forEach { dataset ->
            val url = "${config.swpcBaseUrl}/$dataset.json"
            
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/json")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    when (dataset) {
                        "solar-flares" -> {
                            val data = json.decodeFromString<List<SolarFlare>>(response.body())
                            data.forEach { flare ->
                                val obs = flare.toObservation()
                                observations.add(obs)
                                if (latestCursor == null || obs.tEvent > Instant.parse(latestCursor!!)) {
                                    latestCursor = obs.tEvent.toString()
                                }
                            }
                        }
                        "cme" -> {
                            val data = json.decodeFromString<List<Cme>>(response.body())
                            data.forEach { cme ->
                                val obs = cme.toObservation()
                                observations.add(obs)
                                if (latestCursor == null || obs.tEvent > Instant.parse(latestCursor!!)) {
                                    latestCursor = obs.tEvent.toString()
                                }
                            }
                        }
                        "geomagnetic-storm" -> {
                            val data = json.decodeFromString<List<GeomagneticStorm>>(response.body())
                            data.forEach { storm ->
                                val obs = storm.toObservation()
                                observations.add(obs)
                                if (latestCursor == null || obs.tEvent > Instant.parse(latestCursor!!)) {
                                    latestCursor = obs.tEvent.toString()
                                }
                            }
                        }
                        "solar-wind" -> {
                            val data = json.decodeFromString<List<SolarWind>>(response.body())
                            data.forEach { wind ->
                                val obs = wind.toObservation()
                                observations.add(obs)
                                if (latestCursor == null || obs.tEvent > Instant.parse(latestCursor!!)) {
                                    latestCursor = obs.tEvent.toString()
                                }
                            }
                        }
                        "aurora" -> {
                            val data = json.decodeFromString<Aurora>(response.body())
                            val obs = data.toObservation()
                            observations.add(obs)
                            if (latestCursor == null || obs.tEvent > Instant.parse(latestCursor!!)) {
                                latestCursor = obs.tEvent.toString()
                            }
                        }
                        "radio-blackout" -> {
                            val data = json.decodeFromString<List<RadioBlackout>>(response.body())
                            data.forEach { blackout ->
                                val obs = blackout.toObservation()
                                observations.add(obs)
                                if (latestCursor == null || obs.tEvent > Instant.parse(latestCursor!!)) {
                                    latestCursor = obs.tEvent.toString()
                                }
                            }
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
        // SWPC doesn't provide easy historical API for all products
        return Page(emptyList(), null, false, 0)
    }

    override fun health(): SourceHealth {
        try {
            val request = HttpRequest.newBuilder()
                .uri(URI.create("${config.swpcBaseUrl}/solar-flares.json"))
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
                "poll" to "SWPC JSON feeds for space weather products",
                "backfill" to "Limited - SWPC archives require FTP/NetCDF"
            )
        )
    }
}

// Space Weather types
@Serializable
data class SolarFlare(
    val flrID: String,
    val beginTime: String,
    val peakTime: String,
    val endTime: String,
    val classType: String,
    val sourceLocation: String,
    val activeRegionNum: Int,
    val xrayClass: String,
    val xrayFlux: Double?
) {
    fun toObservation(): Observation {
        val eventTime = Instant.parse(peakTime)
        val now = Instant.now()
        // Solar coordinates - approximate to Earth-facing
        val geo = Wgs84Point(0.0, 0.0, 0.0)
        val h3Cell = H3.latLonToCell(0.0, 0.0, 7)
        
        val quality = when (classType) {
            "X" -> ObservationQuality.HIGH
            "M" -> ObservationQuality.HIGH
            "C" -> ObservationQuality.MEDIUM
            else -> ObservationQuality.LOW
        }
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "noaa-spaceweather",
            providerRecordId = Some(flrID),
            provenance = Provenance(
                sourceId = "noaa-spaceweather",
                providerId = "noaa",
                datasetId = "swpc-solar-flares",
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
                    isPreliminary = false,
                    isRevised = false,
                    hasConflictingSources = false,
                    validationWarnings = emptyList()
                )
            ),
            license = LicenseInfo(
                tag = LicenseTag.PUBLIC_DOMAIN,
                attributionText = Some("Space weather data from NOAA SWPC"),
                licenseUrl = Some("https://www.swpc.noaa.gov"),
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
            uncertainty = Uncertainty.Radius(meters = 1000000.0), // Heliocentric
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "HELIOCENTRIC",
            units = "W/m2",
            variableId = Some("solar-flare"),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "classType" to kotlinx.serialization.json.JsonPrimitive(classType),
                    "sourceLocation" to kotlinx.serialization.json.JsonPrimitive(sourceLocation),
                    "activeRegionNum" to kotlinx.serialization.json.JsonPrimitive(activeRegionNum),
                    "xrayClass" to kotlinx.serialization.json.JsonPrimitive(xrayClass),
                    "xrayFlux" to xrayFlux?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull
                )
            )),
            confidence = 95
        )
    }
}

@Serializable
data class Cme(
    val activityID: String,
    val startTime: String,
    val latitude: Double,
    val longitude: Double,
    val halfAngle: Double,
    val speed: Double,
    val paWidth: Double,
    val type: String,
    val sourceLocation: String,
    val activeRegionNum: Int
) {
    fun toObservation(): Observation {
        val eventTime = Instant.parse(startTime)
        val now = Instant.now()
        val geo = Wgs84Point(latitude, longitude, 0.0)
        val h3Cell = H3.latLonToCell(latitude, longitude, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "noaa-spaceweather",
            providerRecordId = Some(activityID),
            provenance = Provenance(
                sourceId = "noaa-spaceweather",
                providerId = "noaa",
                datasetId = "swpc-cme",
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
                attributionText = Some("Space weather data from NOAA SWPC"),
                licenseUrl = Some("https://www.swpc.noaa.gov"),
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
            uncertainty = Uncertainty.Radius(meters = 1000000.0),
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "HELIOCENTRIC",
            units = "km/s",
            variableId = Some("cme"),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "halfAngle" to kotlinx.serialization.json.JsonPrimitive(halfAngle),
                    "speed" to kotlinx.serialization.json.JsonPrimitive(speed),
                    "paWidth" to kotlinx.serialization.json.JsonPrimitive(paWidth),
                    "type" to kotlinx.serialization.json.JsonPrimitive(type),
                    "sourceLocation" to kotlinx.serialization.json.JsonPrimitive(sourceLocation),
                    "activeRegionNum" to kotlinx.serialization.json.JsonPrimitive(activeRegionNum)
                )
            )),
            confidence = 90
        )
    }
}

@Serializable
data class GeomagneticStorm(
    val kpIndex: Int,
    val gScale: String,
    val startTime: String,
    val endTime: String,
    val peakTime: String,
    val region: String
) {
    fun toObservation(): Observation {
        val eventTime = Instant.parse(peakTime)
        val now = Instant.now()
        val geo = Wgs84Point(0.0, 0.0, 0.0)
        val h3Cell = H3.latLonToCell(0.0, 0.0, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "noaa-spaceweather",
            providerRecordId = Some("${startTime}-${gScale}"),
            provenance = Provenance(
                sourceId = "noaa-spaceweather",
                providerId = "noaa",
                datasetId = "swpc-geomagnetic",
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
                attributionText = Some("Space weather data from NOAA SWPC"),
                licenseUrl = Some("https://www.swpc.noaa.gov"),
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
            uncertainty = Uncertainty.Radius(meters = 1000000.0),
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "HELIOCENTRIC",
            units = "Kp",
            variableId = Some("geomagnetic-storm"),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "kpIndex" to kotlinx.serialization.json.JsonPrimitive(kpIndex),
                    "gScale" to kotlinx.serialization.json.JsonPrimitive(gScale),
                    "region" to kotlinx.serialization.json.JsonPrimitive(region)
                )
            )),
            confidence = 95
        )
    }
}

@Serializable
data class SolarWind(
    val timeTag: String,
    val speed: Double,
    val density: Double,
    val temperature: Double,
    val bx: Double,
    val by: Double,
    val bz: Double,
    val bt: Double,
    val lat: Double,
    val lon: Double
) {
    fun toObservation(): Observation {
        val eventTime = Instant.parse(timeTag)
        val now = Instant.now()
        val geo = Wgs84Point(0.0, 0.0, 0.0)
        val h3Cell = H3.latLonToCell(0.0, 0.0, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "noaa-spaceweather",
            providerRecordId = Some(timeTag),
            provenance = Provenance(
                sourceId = "noaa-spaceweather",
                providerId = "noaa",
                datasetId = "swpc-solar-wind",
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
                attributionText = Some("Space weather data from NOAA SWPC"),
                licenseUrl = Some("https://www.swpc.noaa.gov"),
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
            uncertainty = Uncertainty.Radius(meters = 1000000.0),
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "HELIOCENTRIC",
            units = "km/s",
            variableId = Some("solar-wind"),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "speed" to kotlinx.serialization.json.JsonPrimitive(speed),
                    "density" to kotlinx.serialization.json.JsonPrimitive(density),
                    "temperature" to kotlinx.serialization.json.JsonPrimitive(temperature),
                    "bx" to kotlinx.serialization.json.JsonPrimitive(bx),
                    "by" to kotlinx.serialization.json.JsonPrimitive(by),
                    "bz" to kotlinx.serialization.json.JsonPrimitive(bz),
                    "bt" to kotlinx.serialization.json.JsonPrimitive(bt),
                    "lat" to kotlinx.serialization.json.JsonPrimitive(lat),
                    "lon" to kotlinx.serialization.json.JsonPrimitive(lon)
                )
            )),
            confidence = 95
        )
    }
}

@Serializable
data class Aurora(
    val observationTime: String,
    val forecastTime: String,
    val hemisphere: String,
    val probability: Double,
    val coordinates: List<List<Double>>
) {
    fun toObservation(): Observation {
        val eventTime = Instant.parse(observationTime)
        val now = Instant.now()
        val geo = Wgs84Point(coordinates.firstOrNull()?.get(1) ?: 0.0, coordinates.firstOrNull()?.get(0) ?: 0.0, 0.0)
        val h3Cell = H3.latLonToCell(geo.latitude, geo.longitude, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "noaa-spaceweather",
            providerRecordId = Some(observationTime),
            provenance = Provenance(
                sourceId = "noaa-spaceweather",
                providerId = "noaa",
                datasetId = "swpc-aurora",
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
                attributionText = Some("Space weather data from NOAA SWPC"),
                licenseUrl = Some("https://www.swpc.noaa.gov"),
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
            uncertainty = Uncertainty.Radius(meters = 100000.0),
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = "probability",
            variableId = Some("aurora"),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "forecastTime" to kotlinx.serialization.json.JsonPrimitive(forecastTime),
                    "hemisphere" to kotlinx.serialization.json.JsonPrimitive(hemisphere),
                    "probability" to kotlinx.serialization.json.JsonPrimitive(probability)
                )
            )),
            confidence = 85
        )
    }
}

@Serializable
data class RadioBlackout(
    val messageIssueTime: String,
    val messageCode: String,
    val scale: String,
    val region: String,
    val frequencyRange: String,
    val duration: String
) {
    fun toObservation(): Observation {
        val eventTime = Instant.parse(messageIssueTime)
        val now = Instant.now()
        val geo = Wgs84Point(0.0, 0.0, 0.0)
        val h3Cell = H3.latLonToCell(0.0, 0.0, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "noaa-spaceweather",
            providerRecordId = Some("${messageIssueTime}-${messageCode}"),
            provenance = Provenance(
                sourceId = "noaa-spaceweather",
                providerId = "noaa",
                datasetId = "swpc-radio-blackout",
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
                attributionText = Some("Space weather data from NOAA SWPC"),
                licenseUrl = Some("https://www.swpc.noaa.gov"),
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
            uncertainty = Uncertainty.Radius(meters = 1000000.0),
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "HELIOCENTRIC",
            units = "enum",
            variableId = Some("radio-blackout"),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "messageCode" to kotlinx.serialization.json.JsonPrimitive(messageCode),
                    "scale" to kotlinx.serialization.json.JsonPrimitive(scale),
                    "region" to kotlinx.serialization.json.JsonPrimitive(region),
                    "frequencyRange" to kotlinx.serialization.json.JsonPrimitive(frequencyRange),
                    "duration" to kotlinx.serialization.json.JsonPrimitive(duration)
                )
            )),
            confidence = 90
        )
    }
}