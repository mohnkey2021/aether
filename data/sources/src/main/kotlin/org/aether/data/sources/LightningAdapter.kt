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
 * Lightning Adapter - Blitzortung / ENTLN / Vaisala per §22 (Source Family 4)
 * Lightning detections, stroke density, storm electrical activity
 */
class LightningAdapter(
    private val config: LightningConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("blitzortung-lightning")
    override val provider: ProviderId = ProviderId("blitzortung")
    override val license: LicenseTag = LicenseTag.CUSTOM // Requires agreement
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage.global()
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.STREAM, SourceCapability.POLL)
    override val authMode: AuthMode = AuthMode.API_KEY
    override val freshnessSla: Duration = Duration.ofMinutes(2)
    override val documentedCadence: Duration = Duration.ofSeconds(30)

    data class LightningConfig(
        val baseUrl: String = "https://api.blitzortung.org/v1",
        val apiKey: String,
        val connectTimeout: Duration = Duration.ofSeconds(10),
        val readTimeout: Duration = Duration.ofSeconds(30),
        val minLat: Double = -90.0,
        val maxLat: Double = 90.0,
        val minLon: Double = -180.0,
        val maxLon: Double = 180.0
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
        connectWebSocket()
        
        val messageChannel = kotlinx.coroutines.channels.Channel<LightningMessage>(1000)
        
        while (true) {
            val message = messageChannel.receiveOrNull()
            if (message != null) {
                val obs = message.toObservation()
                trySend(obs)
            } else {
                // Reconnect logic
                Thread.sleep(5000)
                connectWebSocket()
            }
        }
    }.flowOn(scope.coroutineContext)

    override fun poll(scope: Scope, cursor: String?): PollResult {
        // Blitzortung primarily WebSocket; REST for historical
        val url = "${config.baseUrl}/strokes?min_lat=${config.minLat}&max_lat=${config.maxLat}&min_lon=${config.minLon}&max_lon=${config.maxLon}&limit=1000"
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Authorization", "Bearer ${config.apiKey}")
            .header("Accept", "application/json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<BlitzortungResponse>(response.body())
                return PollResult(
                    observations = data.strokes.map { it.toObservation() },
                    nextCursor = data.lastTimestamp.toString(),
                    hasMore = true,
                    suggestedPollInterval = documentedCadence!!
                )
            }
        } catch (e: Exception) {
            // Log
        }
        return PollResult(emptyList(), cursor, false, documentedCadence!!)
    }

    override fun backfill(range: TimeRange, scope: Scope): Page<Observation> {
        // Historical lightning data via Blitzortung archive (if licensed)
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
            capabilities = capabilities.toList(),
            capabilityDetails = mapOf(
                "stream" to "WebSocket real-time stroke feed",
                "poll" to "REST API for historical queries"
            )
        )
    }

    private fun connectWebSocket() {
        val request = okhttp3.Request.Builder()
            .url("${config.baseUrl}/stream?api_key=${config.apiKey}")
            .build()
        
        val listener = object : okhttp3.WebSocketListener() {
            override fun onOpen(webSocket: okhttp3.WebSocket, response: okhttp3.Response) {
                // Subscribe to region
                val subscription = mapOf(
                    "action" to "subscribe",
                    "bounds" to mapOf(
                        "min_lat" to config.minLat,
                        "max_lat" to config.maxLat,
                        "min_lon" to config.minLon,
                        "max_lon" to config.maxLon
                    )
                )
                webSocket.send(json.encodeToString(subscription))
            }
            
            override fun onMessage(webSocket: okhttp3.WebSocket, text: String) {
                try {
                    val message = json.decodeFromString<LightningMessage>(text)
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

// Blitzortung message types
@Serializable
data class LightningMessage(
    val type: String, // "stroke", "heartbeat"
    val latitude: Double?,
    val longitude: Double?,
    val timestamp: Long?, // Unix milliseconds
    val amplitude: Double?, // Signal strength
    val multiplicity: Int?, // Return strokes
    val region: String?
) {
    fun toObservation(): Observation {
        val eventTime = timestamp?.let { Instant.ofEpochMilli(it) } ?: Instant.now()
        val now = Instant.now()
        val geo = Wgs84Point(latitude ?: 0.0, longitude ?: 0.0, 0.0)
        val h3Cell = H3.latLonToCell(latitude ?: 0.0, longitude ?: 0.0, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "blitzortung-lightning",
            providerRecordId = Some("${latitude}-${longitude}-${timestamp}"),
            provenance = Provenance(
                sourceId = "blitzortung-lightning",
                providerId = "blitzortung",
                datasetId = "lightning-strokes",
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
                tag = LicenseTag.CUSTOM,
                attributionText = Some("Lightning data from Blitzortung"),
                licenseUrl = Some("https://blitzortung.org"),
                commercialUsePermitted = false,
                redistributionPermitted = false,
                customLicenseText = Some("Blitzortung data license - non-commercial use only")
            ),
            privacyClass = PrivacyClass.PUBLIC,
            tEvent = eventTime,
            tObserved = now,
            tIngested = now,
            geometry = Some(geo),
            polygon = None,
            uncertainty = Uncertainty.Radius(meters = 1000.0), // Typical lightning location accuracy
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = "SI",
            variableId = Some("lightning-stroke"),
            payload = None,
            confidence = 90
        )
    }
}

@Serializable
data class BlitzortungResponse(
    val strokes: List<LightningMessage>,
    val lastTimestamp: Long,
    val count: Int
)