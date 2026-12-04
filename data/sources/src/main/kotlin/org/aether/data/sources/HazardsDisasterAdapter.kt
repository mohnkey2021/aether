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
 * Hazards/Disaster Declarations Adapter - FEMA / EM-DAT / GDACS / PDC per §22 (Source Family 19)
 * Federal declarations, disaster events, humanitarian crises, impact assessments, recovery tracking
 */
class HazardsDisasterAdapter(
    private val config: HazardsDisasterConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("fema-disasters")
    override val provider: ProviderId = ProviderId("fema")
    override val license: LicenseTag = LicenseTag.PUBLIC_DOMAIN
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage(
        geographicExtent = "US FEMA + EM-DAT global + GDACS global",
        spatialResolution = "county / admin1 / event footprint",
        temporalRange = "1953-present (FEMA) + historical",
        supportedVariables = listOf("declaration", "incident", "impact", "recovery", "hazard-mitigation", "public-assistance", "individual-assistance"),
        knownGaps = "Non-US coverage via EM-DAT/GDACS only"
    )
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.API_KEY
    override val freshnessSla: Duration = Duration.ofHours(6)
    override val documentedCadence: Duration = Duration.ofHours(1)

    data class HazardsDisasterConfig(
        val femaBaseUrl: String = "https://www.fema.gov/api/open/v2",
        val emdatBaseUrl: String = "https://public.emdat.be/api",
        val gdacsBaseUrl: String = "https://www.gdacs.org/api",
        val femaApiKey: String,
        val connectTimeout: Duration = Duration.ofSeconds(30),
        val readTimeout: Duration = Duration.ofSeconds(120),
        val incidentTypes: List<String> = listOf("DR", "EM", "FM", "FS") // DR=Major Disaster, EM=Emergency, FM=Fire Mgmt, FM=Fire Suppression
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
        
        // FEMA Disaster Declarations
        val url = "${config.femaBaseUrl}/DisasterDeclarationsSummaries?\$format=json&\$top=1000&\$orderby=declarationDate%20desc&\$filter=declarationDate%20ge%20${Instant.now().minus(30, kotlinx.datetime.DateTimeUnit.DAY).toString().substring(0,10)}"
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/json")
            .header("Authorization", "Bearer ${config.femaApiKey}")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<FemaDisasterResponse>(response.body())
                data.DisasterDeclarationsSummaries.forEach { summary ->
                    val obs = summary.toObservation()
                    observations.add(obs)
                    if (latestCursor == null || obs.tEvent > Instant.parse(latestCursor!!)) {
                        latestCursor = obs.tEvent.toString()
                    }
                }
            }
        } catch (e: Exception) {
            // Log
        }
        
        // GDACS alerts
        val gdacsUrl = "${config.gdacsBaseUrl}/events?format=json&days=7"
        val gdacsRequest = HttpRequest.newBuilder()
            .uri(URI.create(gdacsUrl))
            .header("Accept", "application/json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(gdacsRequest, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<GdacsResponse>(response.body())
                data.events.forEach { event ->
                    val obs = event.toObservation()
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
        
        val start = range.start.toString().substring(0, 10)
        val end = range.end.toString().substring(0, 10)
        val url = "${config.femaBaseUrl}/DisasterDeclarationsSummaries?\$format=json&\$filter=declarationDate%20ge%20$start%20and%20declarationDate%20le%20$end"
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/json")
            .header("Authorization", "Bearer ${config.femaApiKey}")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<FemaDisasterResponse>(response.body())
                data.DisasterDeclarationsSummaries.forEach { summary ->
                    val obs = summary.toObservation()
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
                .uri(URI.create("${config.femaBaseUrl}/DisasterDeclarationsSummaries?\$format=json&\$top=1"))
                .header("Authorization", "Bearer ${config.femaApiKey}")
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
                "poll" to "FEMA API + GDACS/EM-DAT feeds",
                "backfill" to "Historical declarations via date filters"
            )
        )
    }
}

@Serializable
data class FemaDisasterResponse(
    val DisasterDeclarationsSummaries: List<FemaDisasterSummary>
)

@Serializable
data class FemaDisasterSummary(
    val disasterNumber: Int,
    val declarationType: String,
    val declarationDate: String,
    val incidentType: String,
    val incidentBeginDate: String,
    val incidentEndDate: String?,
    val fyDeclared: Int,
    val state: String,
    val designatedArea: String,
    val declarationTitle: String,
    val ihProgramDeclared: Boolean,
    val iaProgramDeclared: Boolean,
    val paProgramDeclared: Boolean,
    val hmProgramDeclared: Boolean,
    val femaRegion: String,
    val hash: String,
    val lastRefresh: String
) {
    fun toObservation(): Observation {
        val eventTime = Instant.parse(declarationDate + "T00:00:00Z")
        val now = Instant.now()
        
        // Approximate state centroid
        val geo = Wgs84Point(getStateLat(state), getStateLon(state), 0.0)
        val h3Cell = H3.latLonToCell(geo.latitude, geo.longitude, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "fema-disasters",
            providerRecordId = Some("DR-$disasterNumber"),
            provenance = Provenance(
                sourceId = "fema-disasters",
                providerId = "fema",
                datasetId = "fema-declarations",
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
                attributionText = Some("Disaster data from FEMA"),
                licenseUrl = Some("https://www.fema.gov"),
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
            uncertainty = Uncertainty.Radius(meters = 50000.0), // County/state level
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = "enum",
            variableId = Some("disaster-declaration"),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "disasterNumber" to kotlinx.serialization.json.JsonPrimitive(disasterNumber),
                    "declarationType" to kotlinx.serialization.json.JsonPrimitive(declarationType),
                    "incidentType" to kotlinx.serialization.json.JsonPrimitive(incidentType),
                    "incidentBeginDate" to kotlinx.serialization.json.JsonPrimitive(incidentBeginDate),
                    "incidentEndDate" to incidentEndDate?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "state" to kotlinx.serialization.json.JsonPrimitive(state),
                    "designatedArea" to kotlinx.serialization.json.JsonPrimitive(designatedArea),
                    "declarationTitle" to kotlinx.serialization.json.JsonPrimitive(declarationTitle),
                    "ihProgramDeclared" to kotlinx.serialization.json.JsonPrimitive(ihProgramDeclared),
                    "iaProgramDeclared" to kotlinx.serialization.json.JsonPrimitive(iaProgramDeclared),
                    "paProgramDeclared" to kotlinx.serialization.json.JsonPrimitive(paProgramDeclared),
                    "hmProgramDeclared" to kotlinx.serialization.json.JsonPrimitive(hmProgramDeclared),
                    "femaRegion" to kotlinx.serialization.json.JsonPrimitive(femaRegion)
                )
            )),
            confidence = 95
        )
    }
    
    private fun getStateLat(state: String): Double {
        return mapOf(
            "AL" to 32.806671, "AK" to 61.370716, "AZ" to 33.729759, "AR" to 34.969704,
            "CA" to 36.116203, "CO" to 39.059811, "CT" to 41.597782, "DE" to 39.318523,
            "FL" to 27.766279, "GA" to 33.040619, "HI" to 21.094318, "ID" to 44.240459,
            "IL" to 40.349457, "IN" to 39.849426, "IA" to 42.011539, "KS" to 38.526600,
            "KY" to 37.668140, "LA" to 31.169546, "ME" to 44.693947, "MD" to 39.063946,
            "MA" to 42.230171, "MI" to 43.326618, "MN" to 45.694454, "MS" to 32.741646,
            "MO" to 38.456085, "MT" to 46.921925, "NE" to 41.125370, "NV" to 38.313515,
            "NH" to 43.452492, "NJ" to 40.298904, "NM" to 34.840515, "NY" to 42.165726,
            "NC" to 35.630066, "ND" to 47.528912, "OH" to 40.388783, "OK" to 35.565342,
            "OR" to 44.572021, "PA" to 40.590752, "RI" to 41.680893, "SC" to 33.856892,
            "SD" to 44.299782, "TN" to 35.747845, "TX" to 31.054487, "UT" to 40.150032,
            "VT" to 44.045876, "VA" to 37.769337, "WA" to 47.400902, "WV" to 38.491226,
            "WI" to 44.268543, "WY" to 42.755966
        )[state] ?: 39.8283
    }
    
    private fun getStateLon(state: String): Double {
        return mapOf(
            "AL" to -86.791130, "AK" to -152.404419, "AZ" to -111.431221, "AR" to -92.373123,
            "CA" to -119.681564, "CO" to -105.311104, "CT" to -72.755371, "DE" to -75.507141,
            "FL" to -81.686783, "GA" to -83.643074, "HI" to -157.498337, "ID" to -114.478828,
            "IL" to -88.986137, "IN" to -86.258278, "IA" to -93.210526, "KS" to -96.726486,
            "KY" to -84.670067, "LA" to -91.867805, "ME" to -69.381927, "MD" to -76.802101,
            "MA" to -71.530106, "MI" to -84.536095, "MN" to -93.900192, "MS" to -89.678696,
            "MO" to -92.288368, "MT" to -110.454353, "NE" to -98.268082, "NV" to -117.055374,
            "NH" to -71.563896, "NJ" to -74.521011, "NM" to -106.248482, "NY" to -74.948051,
            "NC" to -79.806419, "ND" to -99.784012, "OH" to -82.764915, "OK" to -96.928917,
            "OR" to -122.070938, "PA" to -77.209755, "RI" to -71.511780, "SC" to -80.945007,
            "SD" to -99.438828, "TN" to -86.692345, "TX" to -97.563461, "UT" to -111.862434,
            "VT" to -72.710686, "VA" to -78.169968, "WA" to -121.490494, "WV" to -80.954453,
            "WI" to -89.616508, "WY" to -107.302490
        )[state] ?: -98.5795
    }
}

@Serializable
data class GdacsResponse(
    val events: List<GdacsEvent>
)

@Serializable
data class GdacsEvent(
    val eventid: String,
    val eventtype: String,
    val alertlevel: String,
    val episodeid: String,
    val eventname: String,
    val fromdate: String,
    val todate: String?,
    val country: String,
    val lat: Double,
    val lon: Double,
    val magnitude: Double?,
    val magnitudeunit: String?,
    val population: Int?,
    val vulnerability: Double?,
    val severity: String?,
    val description: String?
) {
    fun toObservation(): Observation {
        val eventTime = Instant.parse(fromdate + "T00:00:00Z")
        val now = Instant.now()
        val geo = Wgs84Point(lat, lon, 0.0)
        val h3Cell = H3.latLonToCell(lat, lon, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "fema-disasters",
            providerRecordId = Some(eventid),
            provenance = Provenance(
                sourceId = "fema-disasters",
                providerId = "gdacs",
                datasetId = "gdacs-alerts",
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
                attributionText = Some("Disaster alerts from GDACS"),
                licenseUrl = Some("https://www.gdacs.org"),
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
            variableId = Some("gdacs-alert"),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "eventtype" to kotlinx.serialization.json.JsonPrimitive(eventtype),
                    "alertlevel" to kotlinx.serialization.json.JsonPrimitive(alertlevel),
                    "eventname" to kotlinx.serialization.json.JsonPrimitive(eventname),
                    "country" to kotlinx.serialization.json.JsonPrimitive(country),
                    "magnitude" to magnitude?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "magnitudeunit" to magnitudeunit?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "population" to population?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "vulnerability" to vulnerability?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "severity" to severity?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "description" to description?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull
                )
            )),
            confidence = 90
        )
    }
}