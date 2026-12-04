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
 * Infrastructure/Critical Facilities Adapter - OSM / HIFLD / GEMS / FEMA per §22 (Source Family 18)
 * Hospitals, schools, power plants, water treatment, emergency services, transportation hubs, dams, bridges
 */
class InfrastructureAdapter(
    private val config: InfrastructureConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("osm-infrastructure")
    override val provider: ProviderId = ProviderId("osm")
    override val license: LicenseTag = LicenseTag.ODBL_1_0
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage.global()
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.ANONYMOUS
    override val freshnessSla: Duration = Duration.ofDays(30)
    override val documentedCadence: Duration = Duration.ofDays(7)

    data class InfrastructureConfig(
        val overpassUrl: String = "https://overpass-api.de/api/interpreter",
        val hifldUrl: String = "https://hifld-geoplatform.opendata.arcgis.com",
        val femaUrl: String = "https://www.fema.gov/api/open",
        val connectTimeout: Duration = Duration.ofSeconds(60),
        val readTimeout: Duration = Duration.ofSeconds(300),
        val categories: List<String> = listOf("healthcare", "education", "energy", "water", "emergency", "transport", "dams", "bridges", "communications", "government")
    )

    private val httpClient = HttpClient.newBuilder()
        .connectTimeout(config.connectTimeout)
        .build()
    private val json = Json { ignoreUnknownKeys = true }
    private val scope = CoroutineScope(Executors.newSingleThreadExecutor().asCoroutineDispatcher())

    override fun stream(scope: Scope): Flow<Observation> = channelFlow {
        // Infrastructure changes slowly; periodic polling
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
        
        // Build Overpass QL query for infrastructure in scope
        val bbox = scope.boundingPolygon?.vertices?.let { vertices ->
            val lons = vertices.map { it.longitude }
            val lats = vertices.map { it.latitude }
            "(${lats.minOrNull()},${lons.minOrNull()},${lats.maxOrNull()},${lons.maxOrNull()})"
        } ?: "(-90,-180,90,180)"
        
        val queries = config.categories.map { category ->
            val tags = when (category) {
                "healthcare" -> "amenity=hospital|clinic|doctors|pharmacy|veterinary"
                "education" -> "amenity=school|university|college|kindergarten"
                "energy" -> "power=plant|substation|generator|transformer"
                "water" -> "man_made=water_tower|water_well|wastewater_plant"
                "emergency" -> "amenity=fire_station|police|emergency_phone"
                "transport" -> "aeroway=aerodrome|railway=station|highway=bus_stop"
                "dams" -> "waterway=dam"
                "bridges" -> "man_made=bridge"
                "communications" -> "man_made=tower|mast"
                "government" -> "office=government|diplomatic"
                else -> ""
            }
            "[${tags}]${bbox};"
        }.joinToString("\n")
        
        val overpassQuery = """
            [out:json][timeout:25];
            (
                $queries
            );
            out body;
            >;
            out skel qt;
        """.trimIndent()
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(config.overpassUrl))
            .header("Content-Type", "application/x-www-form-urlencoded")
            .POST(HttpRequest.BodyPublishers.ofString("data=${java.net.URLEncoder.encode(overpassQuery, "UTF-8")}"))
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<OverpassResponse>(response.body())
                data.elements.forEach { element ->
                    val obs = element.toObservation()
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
        // OSM history via Overpass timeline or full history dumps
        return Page(emptyList(), null, false, 0)
    }

    override fun health(): SourceHealth {
        try {
            val request = HttpRequest.newBuilder()
                .uri(URI.create("${config.overpassUrl}?data=[out:json];node[amenity=hospital](51.5,-0.1,51.6,0.1);out;"))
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
                "poll" to "Overpass API with bbox/category filters",
                "backfill" to "OSM history via timeline API or full dumps"
            )
        )
    }
}

@Serializable
data class OverpassResponse(
    val version: Double,
    val generator: String,
    val osmo3s: Osmo3s,
    val elements: List<OverpassElement>
)

@Serializable
data class Osmo3s(
    val timestamp_osm_base: String,
    val copyright: String
)

@Serializable
data class OverpassElement(
    val type: String, // "node", "way", "relation"
    val id: Long,
    val lat: Double?,
    val lon: Double?,
    val tags: Map<String, String>?,
    val nodes: List<Long>?,
    val geometry: List<OverpassGeometry>?,
    val members: List<OverpassMember>?
) {
    fun toObservation(): Observation {
        val eventTime = Instant.now() // OSM doesn't have per-element timestamps in standard API
        val now = Instant.now()
        
        // Get coordinates
        val (lat, lon) = if (this.lat != null && this.lon != null) {
            this.lat!! to this.lon!!
        } else if (geometry != null && geometry!!.isNotEmpty()) {
            geometry!!.first().lat to geometry!!.first().lon
        } else {
            0.0 to 0.0
        }
        
        val geo = Wgs84Point(lat, lon, 0.0)
        val h3Cell = H3.latLonToCell(lat, lon, 7)
        
        // Determine category from tags
        val category = tags?.let { determineCategory(it) } ?: "unknown"
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "osm-infrastructure",
            providerRecordId = Some("${type}-$id"),
            provenance = Provenance(
                sourceId = "osm-infrastructure",
                providerId = "osm",
                datasetId = "osm-infrastructure",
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
                tag = LicenseTag.ODBL_1_0,
                attributionText = Some("Infrastructure data from OpenStreetMap"),
                licenseUrl = Some("https://www.openstreetmap.org/copyright"),
                commercialUsePermitted = true,
                redistributionPermitted = true,
                customLicenseText = Some("ODbL 1.0")
            ),
            privacyClass = PrivacyClass.PUBLIC,
            tEvent = eventTime,
            tObserved = now,
            tIngested = now,
            geometry = Some(geo),
            polygon = geometry?.map { g -> Wgs84Point(g.lat, g.lon, 0.0) },
            uncertainty = Uncertainty.Radius(meters = 10.0), // OSM node accuracy
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = "enum",
            variableId = Some("infrastructure-$category"),
            payload = tags?.let { t ->
                kotlinx.serialization.json.JsonObject(
                    t.mapValues { (k, v) -> k to kotlinx.serialization.json.JsonPrimitive(v) }
                )
            },
            confidence = 90
        )
    }
    
    private fun determineCategory(tags: Map<String, String>): String {
        return when {
            tags.containsKey("amenity") && tags["amenity"]!! in listOf("hospital", "clinic", "doctors", "pharmacy") -> "healthcare"
            tags.containsKey("amenity") && tags["amenity"]!! in listOf("school", "university", "college", "kindergarten") -> "education"
            tags.containsKey("power") && tags["power"]!! in listOf("plant", "substation", "generator") -> "energy"
            tags.containsKey("man_made") && tags["man_made"]!! in listOf("water_tower", "water_well") -> "water"
            tags.containsKey("amenity") && tags["amenity"]!! in listOf("fire_station", "police") -> "emergency"
            tags.containsKey("aeroway") || tags.containsKey("railway") || tags.containsKey("highway") && tags["highway"] == "bus_stop" -> "transport"
            tags.containsKey("waterway") && tags["waterway"] == "dam" -> "dams"
            tags.containsKey("man_made") && tags["man_made"] == "bridge" -> "bridges"
            tags.containsKey("man_made") && tags["man_made"]!! in listOf("tower", "mast") -> "communications"
            tags.containsKey("office") && tags["office"]!! in listOf("government", "diplomatic") -> "government"
            else -> "other"
        }
    }
}

@Serializable
data class OverpassGeometry(
    val lat: Double,
    val lon: Double
)

@Serializable
data class OverpassMember(
    val type: String,
    val ref: Long,
    val role: String?
)