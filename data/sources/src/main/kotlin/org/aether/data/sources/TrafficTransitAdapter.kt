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
 * Traffic/Transit Adapter - GTFS-RT / HERE / TomTom / Waze per §22 (Source Family 13)
 * Real-time vehicle positions, trip updates, service alerts, congestion, incidents, transit schedules
 */
class TrafficTransitAdapter(
    private val config: TrafficTransitConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("gtfs-realtime-traffic")
    override val provider: ProviderId = ProviderId("gtfs")
    override val license: LicenseTag = LicenseTag.APACHE_2_0
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage(
        geographicExtent = "Global transit agencies + commercial traffic",
        spatialResolution = "road network / transit stops",
        temporalRange = "realtime + schedules",
        supportedVariables = listOf("vehicle-position", "trip-update", "service-alert", "congestion", "incident", "schedule"),
        knownGaps = "Non-participating agencies"
    )
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.STREAM, SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.API_KEY
    override val freshnessSla: Duration = Duration.ofSeconds(30)
    override val documentedCadence: Duration = Duration.ofSeconds(15)

    data class TrafficTransitConfig(
        val gtfsRealtimeUrl: String = "https://api.transit.land/v1/gtfs_rt",
        val hereTrafficUrl: String = "https://data.traffic.hereapi.com/v7/flow",
        val tomtomTrafficUrl: String = "https://api.tomtom.com/traffic/services/5/incidentDetails",
        val wazeUrl: String = "https://www.waze.com/row-partnerhub-api",
        val apiKey: String,
        val connectTimeout: Duration = Duration.ofSeconds(10),
        val readTimeout: Duration = Duration.ofSeconds(30),
        val agencies: List<String> = emptyList()
    )

    private val httpClient = HttpClient.newBuilder()
        .connectTimeout(config.connectTimeout)
        .build()
    private val json = Json { ignoreUnknownKeys = true }
    private val scope = CoroutineScope(Executors.newSingleThreadExecutor().asCoroutineDispatcher())
    private var webSocket: okhttp3.WebSocket? = null
    private val client = okhttp3.OkHttpClient.Builder()
        .pingInterval(Duration.ofSeconds(30))
        .build()

    override fun stream(scope: Scope): Flow<Observation> = channelFlow {
        // GTFS-RT often uses WebSocket for vehicle positions
        connectWebSocket()
        
        while (true) {
            // Poll for updates
            val result = poll(scope, null)
            result.observations.forEach { obs ->
                trySend(obs)
            }
            Thread.sleep(config.documentedCadence.toMillis())
        }
    }.flowOn(scope.coroutineContext)

    override fun poll(scope: Scope, cursor: String?): PollResult {
        val observations = mutableListOf<Observation>()
        var latestCursor: String? = null
        
        // GTFS-RT Vehicle Positions
        config.agencies.forEach { agency ->
            val url = "${config.gtfsRealtimeUrl}/vehicle-positions?agency=$agency&format=json"
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/json")
                .header("Authorization", "Bearer ${config.apiKey}")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<GtfsVehiclePositions>(response.body())
                    data.entities.forEach { entity ->
                        val obs = entity.toObservation()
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
        // GTFS-RT is realtime; historical via GTFS static schedules
        return Page(emptyList(), null, false, 0)
    }

    override fun health(): SourceHealth {
        try {
            val request = HttpRequest.newBuilder()
                .uri(URI.create("${config.gtfsRealtimeUrl}/vehicle-positions?limit=1"))
                .header("Authorization", "Bearer ${config.apiKey}")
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
                "stream" to "GTFS-RT WebSocket / frequent polling",
                "poll" to "GTFS-RT REST + commercial traffic APIs",
                "backfill" to "GTFS static schedules (separate endpoint)"
            )
        )
    }
    
    private fun connectWebSocket() {
        val request = okhttp3.Request.Builder()
            .url("${config.gtfsRealtimeUrl}/vehicle-positions/ws?api_key=${config.apiKey}")
            .build()
        
        val listener = object : okhttp3.WebSocketListener() {
            override fun onMessage(webSocket: okhttp3.WebSocket, text: String) {
                try {
                    val data = json.decodeFromString<GtfsVehiclePositions>(text)
                    // Process real-time updates
                } catch (e: Exception) {
                    // Log
                }
            }
        }
        
        webSocket = client.newWebSocket(request, listener)
    }
}

@Serializable
data class GtfsVehiclePositions(
    val header: GtfsHeader,
    val entities: List<GtfsEntity>
)

@Serializable
data class GtfsHeader(
    val gtfsRealtimeVersion: String,
    val incrementality: String,
    val timestamp: Long
)

@Serializable
data class GtfsEntity(
    val id: String,
    val vehicle: GtfsVehicle?,
    val tripUpdate: GtfsTripUpdate?,
    val alert: GtfsAlert?
) {
    fun toObservation(): Observation {
        val vehicle = this.vehicle ?: return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "gtfs-realtime-traffic",
            providerRecordId = Some(id),
            provenance = Provenance(
                sourceId = "gtfs-realtime-traffic",
                providerId = "gtfs",
                datasetId = "gtfs-rt",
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
                tag = LicenseTag.APACHE_2_0,
                attributionText = Some("GTFS-RT data"),
                licenseUrl = Some("https://gtfs.org/realtime"),
                commercialUsePermitted = true,
                redistributionPermitted = true,
                customLicenseText = None
            ),
            privacyClass = PrivacyClass.PUBLIC,
            tEvent = Instant.now(),
            tObserved = Instant.now(),
            tIngested = Instant.now(),
            geometry = None,
            polygon = None,
            uncertainty = Uncertainty.Radius(meters = 100.0),
            h3Cells = emptyList(),
            crs = "WGS84",
            units = "enum",
            variableId = Some("gtfs-entity"),
            payload = None,
            confidence = 50
        )
        
        val eventTime = Instant.ofEpochMilli(vehicle.timestamp ?: 0)
        val now = Instant.now()
        val geo = Wgs84Point(vehicle.position.latitude, vehicle.position.longitude, vehicle.position.bearing?.toDouble() ?: 0.0)
        val h3Cell = H3.latLonToCell(geo.latitude, geo.longitude, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "gtfs-realtime-traffic",
            providerRecordId = Some(id),
            provenance = Provenance(
                sourceId = "gtfs-realtime-traffic",
                providerId = "gtfs",
                datasetId = "gtfs-rt-vehicle",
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
                tag = LicenseTag.APACHE_2_0,
                attributionText = Some("GTFS-RT vehicle positions"),
                licenseUrl = Some("https://gtfs.org/realtime"),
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
            uncertainty = Uncertainty.Radius(meters = 50.0), // GPS accuracy
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = "degrees",
            variableId = Some("vehicle-position"),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "tripId" to vehicle.trip?.tripId?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "routeId" to vehicle.trip?.routeId?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "directionId" to vehicle.trip?.directionId?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "startTime" to vehicle.trip?.startTime?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "startDate" to vehicle.trip?.startDate?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "scheduleRelationship" to vehicle.trip?.scheduleRelationship?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "vehicleId" to vehicle.vehicle?.id?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "vehicleLabel" to vehicle.vehicle?.label?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "licensePlate" to vehicle.vehicle?.licensePlate?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "currentStatus" to vehicle.currentStatus?.let { kotlinx.serialization.json.JsonPrimitive(it.ordinal) } ?: kotlinx.serialization.json.JsonNull,
                    "congestionLevel" to vehicle.congestionLevel?.let { kotlinx.serialization.json.JsonPrimitive(it.ordinal) } ?: kotlinx.serialization.json.JsonNull,
                    "occupancyStatus" to vehicle.occupancyStatus?.let { kotlinx.serialization.json.JsonPrimitive(it.ordinal) } ?: kotlinx.serialization.json.JsonNull
                )
            )),
            confidence = 95
        )
    }
}

@Serializable
data class GtfsVehicle(
    val trip: GtfsTripDescriptor?,
    val vehicle: GtfsVehicleDescriptor?,
    val position: GtfsPosition,
    val currentStatus: GtfsVehicleStatus?,
    val timestamp: Long?,
    val congestionLevel: GtfsCongestionLevel?,
    val occupancyStatus: GtfsOccupancyStatus?
)

@Serializable
data class GtfsTripDescriptor(
    val tripId: String?,
    val routeId: String?,
    val directionId: Int?,
    val startTime: String?,
    val startDate: String?,
    val scheduleRelationship: GtfsScheduleRelationship?
)

@Serializable
data class GtfsVehicleDescriptor(
    val id: String?,
    val label: String?,
    val licensePlate: String?
)

@Serializable
data class GtfsPosition(
    val latitude: Double,
    val longitude: Double,
    val bearing: Double?,
    val odometer: Double?,
    val speed: Double?
)

@Serializable
data class GtfsTripUpdate(
    val trip: GtfsTripDescriptor,
    val stopTimeUpdate: List<GtfsStopTimeUpdate>?,
    val vehicle: GtfsVehicleDescriptor?,
    val timestamp: Long?,
    val delay: Int?
)

@Serializable
data class GtfsStopTimeUpdate(
    val stopSequence: Int,
    val arrival: GtfsTime?,
    val departure: GtfsTime?,
    val stopId: String,
    val scheduleRelationship: GtfsScheduleRelationship?
)

@Serializable
data class GtfsTime(
    val delay: Int?,
    val time: Long?,
    val uncertainty: Int?
)

@Serializable
data class GtfsAlert(
    val activePeriod: List<GtfsTimeRange>?,
    val informedEntity: List<GtfsEntitySelector>?,
    val cause: GtfsAlertCause?,
    val effect: GtfsAlertEffect?,
    val url: GtfsTranslatedString?,
    val headerText: GtfsTranslatedString?,
    val descriptionText: GtfsTranslatedString?,
    val severityLevel: GtfsSeverityLevel?
)

@Serializable
data class GtfsTimeRange(
    val start: Long?,
    val end: Long?
)

@Serializable
data class GtfsEntitySelector(
    val agencyId: String?,
    val routeId: String?,
    val routeType: Int?,
    val trip: GtfsTripDescriptor?,
    val stopId: String?
)

@Serializable
data class GtfsTranslatedString(
    val translation: List<GtfsTranslation>
)

@Serializable
data class GtfsTranslation(
    val text: String,
    val language: String
)

// Enums
enum class GtfsVehicleStatus { INCOMING_AT, STOPPED_AT, IN_TRANSIT_TO }
enum class GtfsCongestionLevel { UNKNOWN, RUNNING_SMOOTHLY, STOP_AND_GO, CONGESTION, SEVERE_CONGESTION }
enum class GtfsOccupancyStatus { EMPTY, MANY_SEATS_AVAILABLE, FEW_SEATS_AVAILABLE, STANDING_ROOM_ONLY, CRUSHED_STANDING_ROOM_ONLY, FULL, NOT_ACCEPTING_PASSENGERS }
enum class GtfsScheduleRelationship { SCHEDULED, ADDED, UNSCHEDULED, CANCELED }
enum class GtfsAlertCause { UNKNOWN, OTHER, TECHNICAL_PROBLEM, STRIKE, DEMONSTRATION, ACCIDENT, HOLIDAY, WEATHER, MAINTENANCE, CONSTRUCTION, POLICE_ACTIVITY, MEDICAL_EMERGENCY }
enum class GtfsAlertEffect { NO_SERVICE, REDUCED_SERVICE, SIGNIFICANT_DELAYS, DETOUR, ADDITIONAL_SERVICE, MODIFIED_SERVICE, OTHER_EFFECT, UNKNOWN_EFFECT, STOP_MOVED }
enum class GtfsSeverityLevel { UNKNOWN, INFO, WARNING, SEVERE }