package org.aether.data.sources

import kotlinx.coroutines.channels.Channel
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
 * AIS Adapter - AISStream per §6, §22
 * WebSocket connection with bounding box and message type filters
 */
class AisAdapter(
    private val config: AisConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("aisstream")
    override val provider: ProviderId = ProviderId("aisstream")
    override val license: LicenseTag = LicenseTag.FAIR_USE  // Requires G8 sign-off
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC_SENSITIVE
    override val coverage: GeoCoverage = GeoCoverage.global()
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.STREAM, SourceCapability.HEALTH)
    override val authMode: AuthMode = AuthMode.API_KEY
    override val freshnessSla: Duration = Duration.ofSeconds(30)
    override val documentedCadence: Duration = Duration.ofSeconds(10)

    data class AisConfig(
        val apiKey: String,
        val baseUrl: String = "wss://stream.aisstream.io/v0/stream",
        val boundingBoxes: List<BoundingBox> = listOf(BoundingBox(-90.0, -180.0, 90.0, 180.0)), // Global
        val messageTypes: List<String> = listOf("PositionReport", "ShipStaticData", "VoyageData"),
        val connectTimeout: Duration = Duration.ofSeconds(10),
        val reconnectBackoffMs: Long = 5000,
        val maxReconnectAttempts: Int = 10
    )

    data class BoundingBox(
        val minLat: Double,
        val minLon: Double,
        val maxLat: Double,
        val maxLon: Double
    )

    private val json = Json { ignoreUnknownKeys = true }
    private val scope = CoroutineScope(Executors.newSingleThreadExecutor().asCoroutineDispatcher())
    private var webSocket: okhttp3.WebSocket? = null
    private val client = okhttp3.OkHttpClient.Builder()
        .pingInterval(Duration.ofSeconds(30))
        .build()

    override fun stream(scope: Scope): Flow<Observation> = channelFlow {
        connectWebSocket()
        
        // Channel for receiving messages from WebSocket callback
        val messageChannel = Channel<AisMessage>(1000)
        
        // WebSocket listener would send to messageChannel
        // For now, simulate with polling fallback
        
        while (true) {
            val message = messageChannel.receiveOrNull()
            if (message != null) {
                val observations = message.toObservations()
                observations.forEach { trySend(it) }
            } else {
                // Reconnect logic
                Thread.sleep(config.reconnectBackoffMs)
            }
        }
    }.flowOn(scope.coroutineContext)

    override fun poll(scope: Scope, cursor: String?): PollResult {
        // AISStream is primarily WebSocket; REST fallback for specific queries
        return PollResult(emptyList(), cursor, false, documentedCadence!!)
    }

    override fun backfill(range: TimeRange, scope: Scope): Page<Observation> {
        // AISStream doesn't provide historical backfill
        // Would need separate historical AIS provider
        return Page(emptyList(), null, false, 0)
    }

    override fun health(): SourceHealth {
        return SourceHealth(
            sourceId = id.value,
            state = if (webSocket != null) HealthState.HEALTHY else HealthState.DEGRADED,
            lastSuccess = if (webSocket != null) Some(Instant.now()) else None,
            lastFailure = if (webSocket == null) Some(Instant.now()) else None,
            failureReason = if (webSocket == null) Some("WebSocket not connected") else None,
            fallbackInUse = None,
            consecutiveFailures = if (webSocket == null) 1 else 0,
            quotaRemaining = None,
            freshnessSeconds = None,
            circuitOpen = webSocket == null
        )
    }

    override fun discoverCapabilities(): CapabilityManifest {
        return CapabilityManifest(
            sourceId = id.value,
            capabilities = capabilities,
            capabilityDetails = mapOf(
                "stream" to "WebSocket with bounding box filters",
                "health" to "WebSocket connection state"
            )
        )
    }

    private fun connectWebSocket() {
        val request = okhttp3.Request.Builder()
            .url(config.baseUrl)
            .addHeader("Authorization", "Bearer ${config.apiKey}")
            .build()
        
        val listener = object : okhttp3.WebSocketListener() {
            override fun onOpen(webSocket: okhttp3.WebSocket, response: okhttp3.Response) {
                // Send subscription message
                val subscription = AisSubscription(
                    apiKey = config.apiKey,
                    boundingBoxes = config.boundingBoxes.map { bb ->
                        AisBoundingBox(bb.minLat, bb.minLon, bb.maxLat, bb.maxLon)
                    },
                    messageTypes = config.messageTypes
                )
                webSocket.send(json.encodeToString(subscription))
            }
            
            override fun onMessage(webSocket: okhttp3.WebSocket, text: String) {
                try {
                    val message = json.decodeFromString<AisMessage>(text)
                    // messageChannel.send(message) // Would need channel reference
                } catch (e: Exception) {
                    // Log parse error
                }
            }
            
            override fun onFailure(webSocket: okhttp3.WebSocket, t: Throwable, response: okhttp3.Response?) {
                // Trigger reconnect
            }
        }
        
        webSocket = client.newWebSocket(request, listener)
    }
}

// AISStream message types
@Serializable
data class AisSubscription(
    val apiKey: String,
    val boundingBoxes: List<AisBoundingBox>,
    val messageTypes: List<String>
)

@Serializable
data class AisBoundingBox(
    val minLat: Double,
    val minLon: Double,
    val maxLat: Double,
    val maxLon: Double
)

@Serializable
data class AisMessage(
    val messageType: String,
    val metaData: AisMetaData,
    val message: AisMessagePayload
) {
    fun toObservations(): List<Observation> {
        return when (messageType) {
            "PositionReport" -> message.positionReport?.let { listOf(it.toObservation()) } ?: emptyList()
            "ShipStaticData" -> message.shipStaticData?.let { listOf(it.toObservation()) } ?: emptyList()
            "VoyageData" -> message.voyageData?.let { listOf(it.toObservation()) } ?: emptyList()
            else -> emptyList()
        }
    }
}

@Serializable
data class AisMetaData(
    val timeUtc: String,
    val mmsi: String,
    val shipName: String?
)

@Serializable
sealed class AisMessagePayload {
    @Serializable
    data class PositionReport(
        val latitude: Double,
        val longitude: Double,
        val sog: Double?,           // Speed over ground knots
        val cog: Double?,           // Course over ground degrees
        val trueHeading: Int?,      // Degrees 0-359
        val navStatus: Int?,        // Navigation status
        val rateOfTurn: Double?,
        val accuracy: Boolean?      // Position accuracy
    ) : AisMessagePayload() {
        fun toObservation(): Observation {
            val now = Instant.parse(timeUtc) // From metaData
            val geo = Wgs84Point(latitude, longitude, 0.0)
            val h3Cell = H3.latLonToCell(latitude, longitude, 7)
            
            return Observation(
                observationId = java.util.UUID.randomUUID().toString(),
                sourceId = "aisstream",
                providerRecordId = Some(mmsi),
                provenance = Provenance(
                    sourceId = "aisstream",
                    providerId = "aisstream",
                    datasetId = "ais-realtime",
                    adapterVersion = "1.0",
                    retrievalCursor = Some(now.toString()),
                    tObserved = now,
                    tIngested = now,
                    tPublished = None,
                    tEvent = now,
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
                    tag = LicenseTag.FAIR_USE,
                    attributionText = Some("AIS data from AISStream"),
                    licenseUrl = Some("https://aisstream.io"),
                    commercialUsePermitted = false,
                    redistributionPermitted = false,
                    customLicenseText = None
                ),
                privacyClass = PrivacyClass.PUBLIC_SENSITIVE,
                tEvent = now,
                tObserved = now,
                tIngested = now,
                geometry = Some(geo),
                polygon = None,
                uncertainty = Uncertainty.Radius(meters = if (accuracy == true) 10.0 else 100.0),
                h3Cells = listOf(H3Index(h3Cell, 7)),
                crs = "WGS84",
                units = "SI",
                variableId = Some("ais-position"),
                payload = None,
                confidence = 90
            )
        }
    }

    @Serializable
    data class ShipStaticData(
        val shipName: String?,
        val callSign: String?,
        val imo: String?,
        val shipType: Int?,
        val dimensionA: Int?,  // meters
        val dimensionB: Int?,
        val dimensionC: Int?,
        val dimensionD: Int?,
        val eta: String?,
        val destination: String?,
        val draught: Double?   // meters
    ) : AisMessagePayload() {
        fun toObservation(): Observation {
            // Static data - no position, lower frequency
            return Observation(
                observationId = java.util.UUID.randomUUID().toString(),
                sourceId = "aisstream",
                providerRecordId = Some(mmsi),
                provenance = Provenance(
                    sourceId = "aisstream",
                    providerId = "aisstream",
                    datasetId = "ais-static",
                    adapterVersion = "1.0",
                    retrievalCursor = Some(Instant.now().toString()),
                    tObserved = Instant.now(),
                    tIngested = Instant.now(),
                    tPublished = None,
                    tEvent = Instant.now(),
                    tProcessed = None,
                    transformationLineage = None,
                    sourceVersion = "1.0",
                    quality = QualityFlags(
                        quality = ObservationQuality.MEDIUM,
                        isPreliminary = false,
                        isRevised = false,
                        hasConflictingSources = false,
                        validationWarnings = emptyList()
                    )
                ),
                license = LicenseInfo(
                    tag = LicenseTag.FAIR_USE,
                    attributionText = Some("AIS data from AISStream"),
                    licenseUrl = Some("https://aisstream.io"),
                    commercialUsePermitted = false,
                    redistributionPermitted = false,
                    customLicenseText = None
                ),
                privacyClass = PrivacyClass.PUBLIC_SENSITIVE,
                tEvent = Instant.now(),
                tObserved = Instant.now(),
                tIngested = Instant.now(),
                geometry = None,
                polygon = None,
                uncertainty = Uncertainty.Radius(meters = 0.0),
                h3Cells = emptyList(),
                crs = "WGS84",
                units = "SI",
                variableId = Some("ais-static"),
                payload = None,
                confidence = 95
            )
        }
    }

    @Serializable
    data class VoyageData(
        val draught: Double?,
        val destination: String?,
        val eta: String?
    ) : AisMessagePayload() {
        fun toObservation(): Observation {
            return Observation(
                observationId = java.util.UUID.randomUUID().toString(),
                sourceId = "aisstream",
                providerRecordId = Some(mmsi),
                provenance = Provenance(
                    sourceId = "aisstream",
                    providerId = "aisstream",
                    datasetId = "ais-voyage",
                    adapterVersion = "1.0",
                    retrievalCursor = Some(Instant.now().toString()),
                    tObserved = Instant.now(),
                    tIngested = Instant.now(),
                    tPublished = None,
                    tEvent = Instant.now(),
                    tProcessed = None,
                    transformationLineage = None,
                    sourceVersion = "1.0",
                    quality = QualityFlags(
                        quality = ObservationQuality.MEDIUM,
                        isPreliminary = false,
                        isRevised = false,
                        hasConflictingSources = false,
                        validationWarnings = emptyList()
                    )
                ),
                license = LicenseInfo(
                    tag = LicenseTag.FAIR_USE,
                    attributionText = Some("AIS data from AISStream"),
                    licenseUrl = Some("https://aisstream.io"),
                    commercialUsePermitted = false,
                    redistributionPermitted = false,
                    customLicenseText = None
                ),
                privacyClass = PrivacyClass.PUBLIC_SENSITIVE,
                tEvent = Instant.now(),
                tObserved = Instant.now(),
                tIngested = Instant.now(),
                geometry = None,
                polygon = None,
                uncertainty = Uncertainty.Radius(meters = 0.0),
                h3Cells = emptyList(),
                crs = "WGS84",
                units = "SI",
                variableId = Some("ais-voyage"),
                payload = None,
                confidence = 90
            )
        }
    }
}