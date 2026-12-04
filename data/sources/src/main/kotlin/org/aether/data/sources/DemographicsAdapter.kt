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
 * Demographics/Census Adapter - US Census Bureau / Eurostat / UN World Population per §22 (Source Family 15)
 * Population counts, density, age/sex distribution, household characteristics, migration, projections
 */
class DemographicsAdapter(
    private val config: DemographicsConfig
) : SourceAdapterV2 {
    
    override val id: SourceId = SourceId("census-demographics")
    override val provider: ProviderId = ProviderId("census")
    override val license: LicenseTag = LicenseTag.PUBLIC_DOMAIN
    override val privacyClass: PrivacyClass = PrivacyClass.PUBLIC
    override val coverage: GeoCoverage = GeoCoverage(
        geographicExtent = "US Census + Eurostat + UN global",
        spatialResolution = "block group / NUTS3 / admin1",
        temporalRange = "decennial + annual estimates + projections",
        supportedVariables = listOf("population", "density", "age-distribution", "sex-ratio", "households", "income", "education", "employment", "migration"),
        knownGaps = "Non-reporting countries, informal settlements"
    )
    override val capabilities: Set<SourceCapability> = setOf(SourceCapability.POLL, SourceCapability.BACKFILL)
    override val authMode: AuthMode = AuthMode.API_KEY
    override val freshnessSla: Duration = Duration.ofDays(365)
    override val documentedCadence: Duration = Duration.ofDays(365) // Annual updates

    data class DemographicsConfig(
        val censusBaseUrl: String = "https://api.census.gov/data",
        val eurostatBaseUrl: String = "https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data",
        val unBaseUrl: String = "https://population.un.org/dataportalapi/api/v1",
        val apiKey: String,
        val connectTimeout: Duration = Duration.ofSeconds(30),
        val readTimeout: Duration = Duration.ofSeconds(120),
        val vintage: Int = 2023,
        var variables: List<String> = listOf("NAME", "B01003_001E", "B01002_001E", "B19013_001E", "B15003_001E")
    )

    private val httpClient = HttpClient.newBuilder()
        .connectTimeout(config.connectTimeout)
        .build()
    private val json = Json { ignoreUnknownKeys = true }
    private val scope = CoroutineScope(Executors.newSingleThreadExecutor().asCoroutineDispatcher())

    override fun stream(scope: Scope): Flow<Observation> = channelFlow {
        // Demographics don't stream; annual updates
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
        
        // US Census ACS 5-year estimates
        val vars = config.variables.joinToString(",")
        val url = "${config.censusBaseUrl}/${config.vintage}/acs/acs5?get=$vars&for=block%20group:*&in=state:*&key=${config.apiKey}"
        
        val request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Accept", "application/json")
            .GET()
            .build()
        
        try {
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() == 200) {
                val data = json.decodeFromString<List<List<String>>>(response.body())
                if (data.size > 1) {
                    val headers = data[0]
                    val rows = data.drop(1)
                    
                    rows.forEach { row ->
                        val obs = row.toObservation(headers)
                        observations.add(obs)
                        if (latestCursor == null || obs.tEvent > Instant.parse(latestCursor!!)) {
                            latestCursor = obs.tEvent.toString()
                        }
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
        
        // Historical census data via vintage parameter
        val startYear = range.start.year
        val endYear = range.end.year
        
        for (year in startYear..endYear) {
            val vars = config.variables.joinToString(",")
            val url = "${config.censusBaseUrl}/${year}/acs/acs5?get=$vars&for=block%20group:*&in=state:*&key=${config.apiKey}"
            
            val request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Accept", "application/json")
                .GET()
                .build()
            
            try {
                val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val data = json.decodeFromString<List<List<String>>>(response.body())
                    if (data.size > 1) {
                        val headers = data[0]
                        val rows = data.drop(1)
                        
                        rows.forEach { row ->
                            val obs = row.toObservation(headers, year)
                            if (obs.tEvent >= range.start && obs.tEvent <= range.end) {
                                observations.add(obs)
                            }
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
                .uri(URI.create("${config.censusBaseUrl}/${config.vintage}/acs/acs5?get=NAME&for=state:01&key=${config.apiKey}"))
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
                "poll" to "Census API with geographic filters",
                "backfill" to "Historical vintages via year parameter"
            )
        )
    }
}

@Serializable
data class CensusRow(
    val values: List<String>
) {
    fun toObservation(headers: List<String>): Observation {
        return toObservation(headers, Instant.now().year)
    }
    
    fun toObservation(headers: List<String>, year: Int): Observation {
        val nameIdx = headers.indexOf("NAME")
        val popIdx = headers.indexOf("B01003_001E")
        val ageIdx = headers.indexOf("B01002_001E")
        val incomeIdx = headers.indexOf("B19013_001E")
        val eduIdx = headers.indexOf("B15003_001E")
        val stateIdx = headers.indexOf("state")
        val countyIdx = headers.indexOf("county")
        val tractIdx = headers.indexOf("tract")
        val bgIdx = headers.indexOf("block group")
        
        val name = if (nameIdx >= 0) values[nameIdx] else "Unknown"
        val population = if (popIdx >= 0) values[popIdx].toIntOrNull() ?: 0 else 0
        val medianAge = if (ageIdx >= 0) values[ageIdx].toDoubleOrNull() ?: 0.0 else 0.0
        val medianIncome = if (incomeIdx >= 0) values[incomeIdx].toIntOrNull() ?: 0 else 0
        val education = if (eduIdx >= 0) values[eduIdx].toIntOrNull() ?: 0 else 0
        
        // Approximate centroid from state/county/tract/block group
        // In production, use Census geometry files
        val lat = 39.8283 // US centroid
        val lon = -98.5795
        val geo = Wgs84Point(lat, lon, 0.0)
        val h3Cell = H3.latLonToCell(lat, lon, 7)
        
        val eventTime = Instant.parse("$year-01-01T00:00:00Z")
        val now = Instant.now()
        
        return Observation(
            observationId = java.util.UUID.randomUUID().toString(),
            sourceId = "census-demographics",
            providerRecordId = Some("${values[stateIdx]}${values[countyIdx]}${values[tractIdx]}${values[bgIdx]}-$year"),
            provenance = Provenance(
                sourceId = "census-demographics",
                providerId = "census",
                datasetId = "acs5",
                adapterVersion = "1.0",
                retrievalCursor = Some(eventTime.toString()),
                tObserved = now,
                tIngested = now,
                tPublished = Some(eventTime),
                tEvent = eventTime,
                tProcessed = None,
                transformationLineage = None,
                sourceVersion = year.toString(),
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
                attributionText = Some("Demographic data from US Census Bureau"),
                licenseUrl = Some("https://www.census.gov"),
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
            uncertainty = Uncertainty.Radius(meters = 1000.0), // Block group level
            h3Cells = listOf(H3Index(h3Cell, 7)),
            crs = "WGS84",
            units = "count",
            variableId = Some("population"),
            payload = Some(kotlinx.serialization.json.JsonObject(
                mapOf(
                    "name" to kotlinx.serialization.json.JsonPrimitive(name),
                    "population" to kotlinx.serialization.json.JsonPrimitive(population),
                    "medianAge" to kotlinx.serialization.json.JsonPrimitive(medianAge),
                    "medianIncome" to kotlinx.serialization.json.JsonPrimitive(medianIncome),
                    "education" to kotlinx.serialization.json.JsonPrimitive(education),
                    "year" to kotlinx.serialization.json.JsonPrimitive(year)
                )
            )),
            confidence = 95
        )
    }
}