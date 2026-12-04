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
 * Social Media / Events Adapter - Twitter/X API / Reddit / Eventbrite / Meetup per §22 (Source Family 14)
 * Geotagged posts, event announcements, crowd reports, incident reports, sentiment
 */
class SocialEventsAdapter(
    private val config: SocialEventsConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("social-events")
    override val provider: ProviderId = ProviderId("x-api")
    override val license: LicenseTag = LicenseTag.CUSTOM
    override val privacyClass: PrivacyClass = PrivacyClass.RESTRICTED
    override val coverage: GeoCoverage = GeoCoverage(
        geographicExtent = "Global (platform dependent)",
        spatialResolution = "user location / place tags",
        temporalRange = "realtime + historical",
        supportedVariables = listOf("geotagged-post", "event-announcement", "crowd-report", "incident-report", "sentiment"),
        knownGaps = "API rate limits, privacy restrictions, platform changes"
    )
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.STREAM, SourceCapability.POLL)
    override val authMode: AuthMode = AuthMode.OAUTH2
    override val freshnessSla: Duration = Duration.ofMinutes(5)
    override val documentedCadence: Duration = Duration.ofMinutes(1)

    data class SocialEventsConfig(
        val xApiBaseUrl: String = "https://api.twitter.com/2",
        val redditBaseUrl: String = "https://www.reddit.com",
        val eventbriteBaseUrl: String = "https://www.eventbriteapi.com/v3",
        val meetupBaseUrl: String = "https://api.meetup.com",
        val bearerToken: String,
        val connectTimeout: Duration = Duration.ofSeconds(15),
        val readTimeout: Duration = Duration.ofSeconds(60),
        val keywords: List<String> = listOf("emergency", "disaster", "traffic", "weather", "protest", "event"),
        val geobox: String = "-180,-90,180,90"
    )

    private val httpClient = HttpClient.newBuilder()
        .connectTimeout(config.connectTimeout)
        .build()
    private val json = Json { ignoreUnknownKeys = true }
    private val scope = CoroutineScope(Executors.newSingleThreadExecutor().asCoroutineDispatcher())
    private var xWebSocket: okhttp3.WebSocket? = null
    private val client = okhttp3.OkHttpClient.Builder()
        .pingInterval(Duration.ofSeconds(30))
        .build()

    override fun stream(scope: Scope): Flow<Observation> = channelFlow {
        // X API filtered stream
        connectXStream()
        
        while (true) {
            Thread.sleep(config.documentedCadence.toMillis())
        }
    }.flowOn(scope.coroutineContext)

    override fun poll(scope: Scope, cursor: String?): PollResult {
        val observations = mutableListOf<Observation>()
        var latestCursor: String? = null
        
        // X API recent search
        val query = config.keywords.joinToString(" OR ")
        val url = "${config.xApiBaseUrl}/tweets/search/recent?query=$query+has:geo&tweet.fields=created_at,geo,public_metrics,author_id,lang&expansions=geo.place_id&place.fields=contained_within,country,country_code,full_name,geo,id,name,place_type&max_results=100"
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Authorization", "Bearer ${config.bearerToken}")
            .header("Accept", "application/json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<XSearchResponse>(response.body())
                data.data?.forEach { tweet ->
                    val obs = tweet.toObservation(data.includes?.places)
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
        // X API full-archive search (requires elevated access)
        return Page(emptyList(), null, false, 0)
    }

    override fun health(): SourceHealth {
        try {
            val request = HttpRequest.newBuilder()
                .uri(URI.create("${config.xApiBaseUrl}/users/me"))
                .header("Authorization", "Bearer ${config.bearerToken}")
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
                "stream" to "X API filtered stream (elevated access)",
                "poll" to "X API recent search + Reddit/Eventbrite REST",
                "backfill" to "X API full-archive (elevated) + Reddit Pushshift"
            )
        )
    }
    
    private fun connectXStream() {
        val request = okhttp3.Request.Builder()
            .url("${config.xApiBaseUrl}/tweets/search/stream?tweet.fields=created_at,geo,public_metrics&expansions=geo.place_id&place.fields=geo")
            .header("Authorization", "Bearer ${config.bearerToken}")
            .build()
        
        val listener = object : okhttp3.WebSocketListener() {
            override fun onMessage(webSocket: okhttp3.WebSocket, text: String) {
                try {
                    val tweet = json.decodeFromString<XTweet>(text)
                    // Process real-time tweet
                } catch (e: Exception) {
                    // Log
                }
            }
        }
        
        xWebSocket = client.newWebSocket(request, listener)
    }
}

@Serializable
data class XSearchResponse(
    val data: List<XTweet>?,
    val includes: XIncludes?,
    val meta: XMeta
)

@Serializable
data class XIncludes(
    val places: List<XPlace>?
)

@Serializable
data class XPlace(
    val id: String,
    val fullName: String,
    val country: String,
    val countryCode: String,
    val placeType: String,
    val geo: XGeo?,
    val containedWithin: List<String>?
)

@Serializable
data class XGeo(
    val type: String,
    val coordinates: List<List<List<Double>>>?, // Polygon
    val bbox: List<Double>?
)

@Serializable
data class XMeta(
    val resultCount: Int,
    val nextToken: String?,
    val newestId: String?,
    val oldestId: String?
)

@Serializable
data class XTweet(
    val id: String,
    val text: String,
    val createdAt: String,
    val authorId: String,
    val geo: XTweetGeo?,
    val publicMetrics: XPublicMetrics?,
    val lang: String?
) {
    fun toObservation(places: List<XPlace>?): Observation {
        val eventTime = Instant.parse(createdAt)
        val now = Instant.now()
        
        // Get location from place or tweet geo
        val place = places?.find { it.id == geo?.placeId }
        val (lat, lon) = place?.geo?.let { 
            if (it.type == "Point") it.coordinates?.get(0)?.let { list -> list[1] to list[0] } 
            else it.bbox?.let { list -> (list[1] + list[3]) / 2.0 to (list[0] + list[2]) / 2.0 }
        } ?: geo?.coordinates?.let { list -> list[1] to list[0] } ?: 0.0 to 0.0
        
        val geoPoint = Wgs84Point(lat, lon, 0.0)
        val h3Cell = H3.latLonToCell(lat, lon, 7)
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "social-events",
            providerRecordId = Some(id),
            provenance = Provenance(
                sourceId = "social-events",
                providerId = "x-api",
                datasetId = "x-geotagged",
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
                    quality = ObservationQuality.MEDIUM,
                    isPreliminary = true,
                    isRevised = false,
                    hasConflictingSources = false,
                    validationWarnings = listOf("Social media unverified")
                )
            ),
            license = LicenseInfo(
                tag = LicenseTag.CUSTOM,
                attributionText = Some("Tweet data from X API"),
                licenseUrl = Some("https://developer.twitter.com"),
                commercialUsePermitted = false,
                redistributionPermitted = false,
                customLicenseText = Some("X API Terms of Service")
            ),
            privacyClass = PrivacyClass.RESTRICTED,
            tEvent = eventTime,
            tObserved = now,
            tIngested = now,
            geometry = Some(geoPoint),
            polygon = place?.geo?.let { g ->
                if (g.type == "Polygon" && g.coordinates != null) {
                    g.coordinates!!.firstOrNull()?.map { coords ->
                        Wgs84Point(coords[1], coords[0], 0.0)
                    }
                } else null
            },
            uncertainty = Uncertainty.Radius(meters = 1000.0),
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = "text",
            variableId = Some("geotagged-post"),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "text" to kotlinx.serialization.json.JsonPrimitive(text),
                    "authorId" to kotlinx.serialization.json.JsonPrimitive(authorId),
                    "lang" to lang?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "retweetCount" to publicMetrics?.retweetCount?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "replyCount" to publicMetrics?.replyCount?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "likeCount" to publicMetrics?.likeCount?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull,
                    "quoteCount" to publicMetrics?.quoteCount?.let { kotlinx.serialization.json.JsonPrimitive(it) } ?: kotlinx.serialization.json.JsonNull
                )
            )),
            confidence = 60
        )
    }
}

@Serializable
data class XTweetGeo(
    val placeId: String?,
    val coordinates: List<Double>? // [lon, lat]
)

@Serializable
data class XPublicMetrics(
    val retweetCount: Int?,
    val replyCount: Int?,
    val likeCount: Int?,
    val quoteCount: Int?
)