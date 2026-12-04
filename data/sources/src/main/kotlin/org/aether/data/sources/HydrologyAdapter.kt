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
 * Hydrology/Floods Adapter - USGS Water / ECCC Hydrometric per §22 (Source Family 8)
 * River stage, streamflow, reservoir level, flood extent, water quality
 */
class HydrologyAdapter(
    private val config: HydrologyConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("usgs-hydrology")
    override val provider: ProviderId = ProviderId("usgs")
    override val license: LicenseTag = LicenseTag.PUBLIC_DOMAIN
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage(
        geographicExtent = "US + Canada",
        spatialResolution = "station-based",
        temporalRange = "realtime + historical",
        supportedVariables = listOf("stage", "flow", "temperature", "conductance", "ph", "turbidity"),
        knownGaps = "Non-US/Canada limited"
    )
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.STREAM, SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.ANONYMOUS
    override val freshnessSla: Duration = Duration.ofMinutes(15)
    override val documentedCadence: Duration = Duration.ofMinutes(5)

    data class HydrologyConfig(
        val baseUrl: String = "https://waterservices.usgs.gov/nwis/iv",
        val connectTimeout: Duration = Duration.ofSeconds(15),
        val readTimeout: Duration = Duration.ofSeconds(60),
        val parameters: List<String> = listOf("00060", "00065", "00010", "00095", "00400", "63680"), // flow, stage, temp, conductance, pH, turbidity
        val period: String = "P1D" // ISO 8601 duration
    )

    private val httpClient = HttpClient.newBuilder()
        .connectTimeout(config.connectTimeout)
        .build()
    private val json = Json { ignoreUnknownKeys = true }
    private val scope = CoroutineScope(Executors.newSingleThreadExecutor().asCoroutineDispatcher())

    override fun stream(scope: Scope): Flow<Observation> = channelFlow {
        // USGS Water Services supports WaterML 2.0 via REST; no native WebSocket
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
        
        // Build bbox from scope
        val bbox = scope.boundingPolygon?.vertices?.let { vertices ->
            val lons = vertices.map { it.longitude }
            val lats = vertices.map { it.latitude }
            "${lons.minOrNull()},${lats.minOrNull()},${lons.maxOrNull()},${lats.maxOrNull()}"
        } ?: "-125,24,-66,49" // CONUS default
        
        val params = config.parameters.joinToString(",")
        val url = "${config.baseUrl}?format=json&bBox=$bbox&parameterCd=$params&period=${config.period}&siteStatus=active"
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<UsgsWaterResponse>(response.body())
                data.value.timeSeries.forEach { ts ->
                    val obs = ts.toObservation()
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
        
        val bbox = scope.boundingPolygon?.vertices?.let { vertices ->
            val lons = vertices.map { it.longitude }
            val lats = vertices.map { it.latitude }
            "${lons.minOrNull()},${lats.minOrNull()},${lons.maxOrNull()},${lats.maxOrNull()}"
        } ?: "-125,24,-66,49"
        
        val params = config.parameters.joinToString(",")
        val start = range.start.toString().substring(0, 19).replace("T", "T")
        val end = range.end.toString().substring(0, 19).replace("T", "T")
        val url = "${config.baseUrl}?format=json&bBox=$bbox&parameterCd=$params&startDT=$start&endDT=$end&siteStatus=active"
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<UsgsWaterResponse>(response.body())
                data.value.timeSeries.forEach { ts ->
                    ts.values.forEach { value ->
                        val obs = value.toObservation(ts)
                        if (obs.tEvent >= range.start && obs.tEvent <= range.end) {
                            observations.add(obs)
                        }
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
                .uri(URI.create("${config.baseUrl}?format=json&sites=01646500&parameterCd=00060&period=P1H"))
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
                "stream" to "Polling WaterML 2.0 JSON (no native WebSocket)",
                "poll" to "REST with bbox/parameter/date filters",
                "backfill" to "Historical data via startDT/endDT"
            )
        )
    }
}

// USGS Water Services JSON response types
@Serializable
data class UsgsWaterResponse(
    val name: String,
    val declaredType: String,
    val scope: String,
    val value: UsgsWaterValue,
    val globalScope: Boolean,
    val typeSubstituted: Boolean
)

@Serializable
data class UsgsWaterValue(
    val queryInfo: UsgsQueryInfo,
    val timeSeries: List<UsgsTimeSeries>
)

@Serializable
data class UsgsQueryInfo(
    val criteria: UsgsCriteria,
    val note: List<UsgsNote>
)

@Serializable
data class UsgsCriteria(
    val locationParam: String,
    val parameterParam: String,
    val periodParam: String
)

@Serializable
data class UsgsNote(
    val title: String,
    val value: String
)

@Serializable
data class UsgsTimeSeries(
    val sourceInfo: UsgsSourceInfo,
    val variable: UsgsVariable,
    val values: List<UsgsValue>
) {
    fun toObservation(): Observation {
        val firstValue = values.firstOrNull() ?: return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "usgs-hydrology",
            providerRecordId = Some(sourceInfo.siteCode.firstOrNull()?.value ?: "unknown"),
            provenance = Provenance(
                sourceId = "usgs-hydrology",
                providerId = "usgs",
                datasetId = "water-iv",
                adapterVersion = "1.0",
                retrievalCursor = Some(Instant.now().toString()),
                tObserved = Instant.now(),
                tIngested = Instant.now(),
                tPublished = None,
                tEvent = Instant.now(),
                tProcessed = None,
                transformationLineage = None,
                sourceVersion = "1",
                quality = QualityFlags(
                    quality = ObservationQuality.LOW,
                    isPreliminary = true,
                    isRevised = false,
                    hasConflictingSources = false,
                    validationWarnings = emptyList()
                )
            ),
            license = LicenseInfo(
                tag = LicenseTag.PUBLIC_DOMAIN,
                attributionText = Some("Water data from USGS"),
                licenseUrl = Some("https://waterservices.usgs.gov"),
                commercialUsePermitted = true,
                redistributionPermitted = true,
                customLicenseText = None
            ),
            privacyClass = PrivacyClass.PUBLIC,
            tEvent = Instant.now(),
            tObserved = Instant.now(),
            tIngested = Instant.now(),
            geometry = Some(Wgs84Point(sourceInfo.geoLocation.geogLocation.latitude, sourceInfo.geoLocation.geogLocation.longitude, 0.0)),
            polygon = None,
            uncertainty = Uncertainty.Radius(meters = 100.0),
            h3Cells = listOf(H3Index(H3.latLonToCell(sourceInfo.geoLocation.geogLocation.latitude, sourceInfo.geoLocation.geogLocation.longitude, 7), 7)),
            crs = "WGS84",
            units = variable.unit.unitCode,
            variableId = Some(variable.variableCode.firstOrNull()?.value ?: "unknown"),
            payload = None,
            confidence = 80
        )
    }
}

@Serializable
data class UsgsSourceInfo(
    val siteCode: List<UsgsSiteCode>,
    val siteName: String,
    val geoLocation: UsgsGeoLocation
)

@Serializable
data class UsgsSiteCode(
    val value: String,
    val network: String,
    val agencyCode: String
)

@Serializable
data class UsgsGeoLocation(
    val geogLocation: UsgsLatLon
)

@Serializable
data class UsgsLatLon(
    val latitude: Double,
    val longitude: Double
)

@Serializable
data class UsgsVariable(
    val variableCode: List<UsgsVariableCode>,
    val variableName: String,
    val variableDescription: String,
    val valueType: String,
    val unit: UsgsUnit,
    val noDataValue: Double
)

@Serializable
data class UsgsVariableCode(
    val value: String,
    val vocabulary: String
)

@Serializable
data class UsgsUnit(
    val unitCode: String,
    val unitName: String
)

@Serializable
data class UsgsValue(
    val value: List<UsgsValueItem>,
    val qualifier: List<UsgsQualifier>?,
    val method: List<UsgsMethod>?
) {
    fun toObservation(ts: UsgsTimeSeries): Observation {
        val item = value.firstOrNull() ?: return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "usgs-hydrology",
            providerRecordId = Some(ts.sourceInfo.siteCode.firstOrNull()?.value ?: "unknown"),
            provenance = Provenance(
                sourceId = "usgs-hydrology",
                providerId = "usgs",
                datasetId = "water-iv",
                adapterVersion = "1.0",
                retrievalCursor = Some(Instant.now().toString()),
                tObserved = Instant.now(),
                tIngested = Instant.now(),
                tPublished = None,
                tEvent = Instant.now(),
                tProcessed = None,
                transformationLineage = None,
                sourceVersion = "1",
                quality = QualityFlags(
                    quality = ObservationQuality.LOW,
                    isPreliminary = true,
                    isRevised = false,
                    hasConflictingSources = false,
                    validationWarnings = emptyList()
                )
            ),
            license = LicenseInfo(
                tag = LicenseTag.PUBLIC_DOMAIN,
                attributionText = Some("Water data from USGS"),
                licenseUrl = Some("https://waterservices.usgs.gov"),
                commercialUsePermitted = true,
                redistributionPermitted = true,
                customLicenseText = None
            ),
            privacyClass = PrivacyClass.PUBLIC,
            tEvent = Instant.now(),
            tObserved = Instant.now(),
            tIngested = Instant.now(),
            geometry = Some(Wgs84Point(ts.sourceInfo.geoLocation.geogLocation.latitude, ts.sourceInfo.geoLocation.geogLocation.longitude, 0.0)),
            polygon = None,
            uncertainty = Uncertainty.Radius(meters = 100.0),
            h3Cells = listOf(H3Index(H3.latLonToCell(ts.sourceInfo.geoLocation.geogLocation.latitude, ts.sourceInfo.geoLocation.geogLocation.longitude, 7), 7)),
            crs = "WGS84",
            units = ts.variable.unit.unitCode,
            variableId = Some(ts.variable.variableCode.firstOrNull()?.value ?: "unknown"),
            payload = None,
            confidence = 80
        )
        
        val eventTime = Instant.parse(item.dateTime)
        val now = Instant.now()
        val geo = Wgs84Point(ts.sourceInfo.geoLocation.geogLocation.latitude, ts.sourceInfo.geoLocation.geogLocation.longitude, 0.0)
        val h3Cell = H3.latLonToCell(geo.latitude, geo.longitude, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "usgs-hydrology",
            providerRecordId = Some("${ts.sourceInfo.siteCode.firstOrNull()?.value}-${ts.variable.variableCode.firstOrNull()?.value}-${item.dateTime}"),
            provenance = Provenance(
                sourceId = "usgs-hydrology",
                providerId = "usgs",
                datasetId = "water-iv",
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
                attributionText = Some("Water data from USGS"),
                licenseUrl = Some("https://waterservices.usgs.gov"),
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
            uncertainty = Uncertainty.Radius(meters = 100.0),
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = ts.variable.unit.unitCode,
            variableId = Some(ts.variable.variableCode.firstOrNull()?.value ?: "unknown"),
            payload = None,
            confidence = 95
        )
    }
}

@Serializable
data class UsgsValueItem(
    val value: String,
    val dateTime: String,
    val qualifier: List<String>?
)

@Serializable
data class UsgsQualifier(
    val qualifierCode: String,
    val qualifierDescription: String
)

@Serializable
data class UsgsMethod(
    val methodID: String,
    val methodDescription: String
)