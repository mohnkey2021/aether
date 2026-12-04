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
 * Radiation/Mesonet Adapter - NOAA Mesonet / EURADOS / RadNet per §22 (Source Family 6)
 * Gamma dose rate, neutron flux, radionuclide concentrations, weather station data
 */
class RadiationAdapter(
    private val config: RadiationConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("noaa-mesonet-radiation")
    override val provider: ProviderId = ProviderId("noaa")
    override val license: LicenseTag = LicenseTag.PUBLIC_DOMAIN
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage(
        geographicExtent = "US Mesonet stations + EURADOS Europe",
        spatialResolution = "station-based (~10-50km)",
        temporalRange = "realtime + historical",
        supportedVariables = listOf("gamma-dose-rate", "neutron-flux", "radionuclide", "temperature", "wind", "pressure"),
        knownGaps = "Oceanic regions sparse"
    )
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.ANONYMOUS
    override val freshnessSla: Duration = Duration.ofHours(1)
    override val documentedCadence: Duration = Duration.ofMinutes(15)

    data class RadiationConfig(
        val mesonetBaseUrl: String = "https://mesonet.agron.iastate.edu/json",
        val radnetBaseUrl: String = "https://www.epa.gov/radnet",
        val connectTimeout: Duration = Duration.ofSeconds(15),
        val readTimeout: Duration = Duration.ofSeconds(60),
        val stationIds: List<String> = emptyList() // Empty = all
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
        
        // Iowa Environmental Mesonet - realtime radiation
        val url = "${config.mesonetBaseUrl}/current.py?network=RADNET&format=json"
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<MesonetResponse>(response.body())
                data.features.forEach { feature ->
                    val obs = feature.toObservation()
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
        
        // Historical mesonet data
        val start = range.start.toString().substring(0, 10)
        val end = range.end.toString().substring(0, 10)
        val url = "${config.mesonetBaseUrl}/timeseries.py?network=RADNET&start=$start&end=$end&format=json"
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<MesonetTimeseriesResponse>(response.body())
                data.features.forEach { feature ->
                    val obs = feature.toObservation()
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
                .uri(URI.create("${config.mesonetBaseUrl}/current.py?network=RADNET&limit=1"))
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
                "poll" to "Iowa Mesonet JSON API",
                "backfill" to "Timeseries endpoint with date range"
            )
        )
    }
}

@Serializable
data class MesonetResponse(
    val type: String,
    val features: List<MesonetFeature>
)

@Serializable
data class MesonetFeature(
    val type: String,
    val id: String,
    val geometry: MesonetGeometry,
    val properties: MesonetProperties
) {
    fun toObservation(): Observation {
        val eventTime = Instant.parse(properties.valid)
        val now = Instant.now()
        val geo = Wgs84Point(geometry.coordinates[1], geometry.coordinates[0], properties.elevation?.toDouble() ?: 0.0)
        val h3Cell = H3.latLonToCell(geo.latitude, geo.longitude, 7)
        
        // Extract radiation value from properties
        val gammaDoseRate = properties.gamma_dose_rate?.toDouble()
        val variableId = if (gammaDoseRate != null) "gamma-dose-rate" else "weather"
        val value = gammaDoseRate ?: properties.tmpf?.toDouble() ?: 0.0
        val units = if (gammaDoseRate != null) "nGy/h" else "F"
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "noaa-mesonet-radiation",
            providerRecordId = Some("${properties.station}-${properties.valid}"),
            provenance = Provenance(
                sourceId = "noaa-mesonet-radiation",
                providerId = "noaa",
                datasetId = "mesonet-radiation",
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
                attributionText = Some("Mesonet data from Iowa State University / NOAA"),
                licenseUrl = Some("https://mesonet.agron.iastate.edu"),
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
            uncertainty = Uncertainty.Radius(meters = 500.0),
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = units,
            variableId = Some(variableId),
            payload = None,
            confidence = 90
        )
    }
}

@Serializable
data class MesonetGeometry(
    val type: String,
    val coordinates: List<Double>
)

@Serializable
data class MesonetProperties(
    val station: String,
    val network: String,
    val valid: String,
    val tmpf: String?,
    val dwpf: String?,
    val relh: String?,
    val drct: String?,
    val sknt: String?,
    valalti: String?,
    val mslp: String?,
    val vsby: String?,
    val gust: String?,
    val skyl1: String?,
    val skyl2: String?,
    val skyl3: String?,
    val skyl4: String?,
    val wxcodes: String?,
    val ice_accretion_1hr: String?,
    val ice_accretion_3hr: String?,
    val ice_accretion_6hr: String?,
    val feel: String?,
    val relh_f: String?,
    val tmpc: String?,
    val dwpc: String?,
    val elevation: String?,
    val gamma_dose_rate: String?,
    val neutron_flux: String?,
    val radionuclide: String?
)

@Serializable
data class MesonetTimeseriesResponse(
    val type: String,
    val features: List<MesonetFeature>
)