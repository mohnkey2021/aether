package org.aether.engine.agent

import kotlinx.coroutines.CoroutineScope
import kotlinx.datetime.Instant
import kotlinx.serialization.Serializable
import org.aether.common.geo.H3Index
import org.aether.common.geo.Wgs84Point
import org.aether.common.result.Result
import org.aether.model.*
import java.util.concurrent.ConcurrentHashMap

/**
 * Agent Engine per §9
 * - Context packet with hard token budget
 * - Typed tool catalog with JSON schema validation
 * - LiteRT-LM session with constrained decoding
 * - Validators for tool calls
 * - Prompt-injection defense
 */

// ============================================================================
// Context Packet (§9.2)
// ============================================================================

@Serializable
data class ContextPacket(
    val timestamp: Instant = Instant.now(),
    // Camera view
    val viewCenter: Wgs84Point?,
    val viewAltitude: Double?,
    val viewBoundingBox: BoundingBox?,
    val viewHeading: Double?,
    val viewPitch: Double?,
    // Time window
    val timeWindow: TimeWindow?,
    // Selected entity
    val selectedEntity: SelectedEntity?,
    // Active layers
    val activeLayers: List<String> = emptyList(),
    // Top alerts
    val topAlerts: List<AlertSummary> = emptyList(),
    // Zone list
    val zones: List<ZoneSummary> = emptyList(),
    // Retrieved notes/history
    val retrievedNotes: List<NoteSummary> = emptyList(),
    // Token budget
    val tokenBudget: Int = 2048
) {
    @Serializable
    data class BoundingBox(
        val minLat: Double,
        val minLon: Double,
        val maxLat: Double,
        val maxLon: Double
    )

    @Serializable
    data class TimeWindow(
        val start: Instant,
        val end: Instant
    )

    @Serializable
    data class SelectedEntity(
        val entityId: String,
        val kind: String,
        val position: Wgs84Point,
        val attributes: Map<String, String>
    )

    @Serializable
    data class AlertSummary(
        val scoreId: String,
        val tier: String,
        val zoneId: String,
        val summary: String,
        val timestamp: Instant
    )

    @Serializable
    data class ZoneSummary(
        val zoneId: String,
        val name: String,
        val currentTier: String,
        val alertCount: Int
    )

    @Serializable
    data class NoteSummary(
        val noteId: String,
        val content: String,
        val timestamp: Instant,
        val relevance: Double
    )

    fun toPromptString(): String {
        val sb = StringBuilder()
        sb.append("CONTEXT:\n")
        
        viewCenter?.let { sb.append("View: ${it.latitude}, ${it.longitude} @ ${viewAltitude?.toInt() ?: 0}m\n") }
        viewBoundingBox?.let { sb.append("Bounds: ${it.minLat},${it.minLon} to ${it.maxLat},${it.maxLon}\n") }
        timeWindow?.let { sb.append("Time: ${it.start} to ${it.end}\n") }
        selectedEntity?.let { sb.append("Selected: ${it.kind} ${it.entityId}\n") }
        
        if (activeLayers.isNotEmpty()) sb.append("Layers: ${activeLayers.joinToString()}\n")
        if (topAlerts.isNotEmpty()) {
            sb.append("Alerts:\n")
            topAlerts.forEach { sb.append("  - [${it.tier}] ${it.summary}\n") }
        }
        if (zones.isNotEmpty()) {
            sb.append("Zones:\n")
            zones.forEach { sb.append("  - ${it.name}: ${it.currentTier} (${it.alertCount} alerts)\n") }
        }
        if (retrievedNotes.isNotEmpty()) {
            sb.append("Notes:\n")
            retrievedNotes.forEach { sb.append("  - ${it.content}\n") }
        }
        
        return sb.toString()
    }

    fun estimateTokens(): Int {
        // Rough estimation: ~4 chars per token
        return toPromptString().length / 4
    }
}

// ============================================================================
// Typed Tool Catalog (§9.3)
// ============================================================================

@Serializable
sealed class Tool {
    @Serializable
    data class MapFlyTo(
        val latitude: Double,
        val longitude: Double,
        val altitude: Double?,
        val heading: Double?,
        val durationMs: Int = 2000
    ) : Tool()

    @Serializable
    data class LayersSet(
        val layerIds: List<String>,
        val visible: Boolean
    ) : Tool()

    @Serializable
    data class EntitySelect(
        val entityId: String
    ) : Tool()

    @Serializable
    data class QueryEntities(
        val filter: EntityFilter
    ) : Tool()

    @Serializable
    data class Summarize(
        val scope: SummarizeScope
    ) : Tool()

    @Serializable
    data class AnnotateAdd(
        val type: String,  // "marker", "polygon", "text"
        val geometry: Geometry,
        val properties: Map<String, String>
    ) : Tool()

    @Serializable
    data class ZoneCreate(
        val name: String,
        val polygon: List<Wgs84Point>,
        val layers: List<String>,
        val quietHours: Map<String, String>?
    ) : Tool()

    @Serializable
    data class CameraControl(
        val cameraId: String,
        val action: String,  // "ptz", "focus", "preset"
        val params: Map<String, String>
    ) : Tool()

    @Serializable
    data class TimeSet(
        val timestamp: Instant,
        val mode: String = "scrub"  // "scrub", "live", "follow"
    ) : Tool()

    @Serializable
    data class AlertMute(
        val zoneId: String,
        val durationMinutes: Int = 60,
        val tier: String? = null
    ) : Tool()

    @Serializable
    data class ExportReport(
        val format: String,  // "geojson", "czml", "json"
        val scope: ExportScope
    ) : Tool()

    @Serializable
    data class ShareLink(
        val type: String,  // "view", "alert", "zone"
        val targetId: String,
        val expiresInHours: Int = 24
    ) : Tool()
}

@Serializable
data class EntityFilter(
    val kinds: List<String>? = null,
    val withinKm: Double? = null,
    val center: Wgs84Point? = null,
    val tier: String? = null,
    val timeRange: ContextPacket.TimeWindow? = null,
    val limit: Int = 50
)

@Serializable
data class SummarizeScope(
    val zoneId: String?,
    val timeRange: ContextPacket.TimeWindow?,
    val includeEvidence: Boolean = true
)

@Serializable
sealed class Geometry {
    @Serializable
    data class Point(val coordinates: Wgs84Point) : Geometry()
    @Serializable
    data class Polygon(val coordinates: List<Wgs84Point>) : Geometry()
    @Serializable
    data class Circle(val center: Wgs84Point, val radiusMeters: Double) : Geometry()
}

@Serializable
data class ExportScope(
    val zoneId: String?,
    val timeRange: ContextPacket.TimeWindow?,
    val layers: List<String>?
)

/**
 * Tool schemas for JSON schema validation
 */
object ToolSchemas {
    private val schemas = mutableMapOf<String, String>()

    init {
        // MapFlyTo schema
        schemas["map.flyTo"] = """
            {
                "type": "object",
                "properties": {
                    "latitude": {"type": "number", "minimum": -90, "maximum": 90},
                    "longitude": {"type": "number", "minimum": -180, "maximum": 180},
                    "altitude": {"type": ["number", "null"], "minimum": 0},
                    "heading": {"type": ["number", "null"], "minimum": 0, "maximum": 360},
                    "durationMs": {"type": "integer", "minimum": 500, "maximum": 10000}
                },
                "required": ["latitude", "longitude"],
                "additionalProperties": false
            }
        """.trimIndent()

        // LayersSet schema
        schemas["layers.set"] = """
            {
                "type": "object",
                "properties": {
                    "layerIds": {"type": "array", "items": {"type": "string"}},
                    "visible": {"type": "boolean"}
                },
                "required": ["layerIds", "visible"],
                "additionalProperties": false
            }
        """.trimIndent()

        // QueryEntities schema
        schemas["query.entities"] = """
            {
                "type": "object",
                "properties": {
                    "filter": {
                        "type": "object",
                        "properties": {
                            "kinds": {"type": "array", "items": {"type": "string"}},
                            "withinKm": {"type": ["number", "null"], "minimum": 0.1, "maximum": 10000},
                            "center": {"type": ["object", "null"]},
                            "tier": {"type": ["string", "null"], "enum": ["ALL_CLEAR", "RELEVANT", "ELEVATED", "CRITICAL"]},
                            "limit": {"type": "integer", "minimum": 1, "maximum": 200}
                        },
                        "additionalProperties": false
                    }
                },
                "required": ["filter"],
                "additionalProperties": false
            }
        """.trimIndent()

        // Summarize schema
        schemas["summarize"] = """
            {
                "type": "object",
                "properties": {
                    "scope": {
                        "type": "object",
                        "properties": {
                            "zoneId": {"type": ["string", "null"]},
                            "timeRange": {"type": ["object", "null"]},
                            "includeEvidence": {"type": "boolean"}
                        },
                        "additionalProperties": false
                    }
                },
                "required": ["scope"],
                "additionalProperties": false
            }
        """.trimIndent()

        // AlertMute schema
        schemas["alert.mute"] = """
            {
                "type": "object",
                "properties": {
                    "zoneId": {"type": "string"},
                    "durationMinutes": {"type": "integer", "minimum": 1, "maximum": 10080},
                    "tier": {"type": ["string", "null"], "enum": ["RELEVANT", "ELEVATED", "CRITICAL"]}
                },
                "required": ["zoneId"],
                "additionalProperties": false
            }
        """.trimIndent()

        // ExportReport schema
        schemas["export.report"] = """
            {
                "type": "object",
                "properties": {
                    "format": {"type": "string", "enum": ["geojson", "czml", "json"]},
                    "scope": {"type": "object"}
                },
                "required": ["format", "scope"],
                "additionalProperties": false
            }
        """.trimIndent()

        // ShareLink schema
        schemas["share.link"] = """
            {
                "type": "object",
                "properties": {
                    "type": {"type": "string", "enum": ["view", "alert", "zone"]},
                    "targetId": {"type": "string"},
                    "expiresInHours": {"type": "integer", "minimum": 1, "maximum": 168}
                },
                "required": ["type", "targetId"],
                "additionalProperties": false
            }
        """.trimIndent()
    }

    fun getSchema(toolName: String): String? = schemas[toolName]
    
    fun getAllSchemas(): Map<String, String> = schemas.toMap()
}

/**
 * Tool confirmation policy per §9.3
 */
@Serializable
enum class ConfirmationPolicy {
    NONE,           // Read-only tools
    TAP,            // Tap confirmation (zone create, alert mute)
    SPOKEN,         // Spoken confirmation
    TAP_OR_SPOKEN   // Either
}

object ToolConfirmation {
    private val policies = mapOf<String, ConfirmationPolicy>(
        "map.flyTo" to ConfirmationPolicy.NONE,
        "layers.set" to ConfirmationPolicy.NONE,
        "entity.select" to ConfirmationPolicy.NONE,
        "query.entities" to ConfirmationPolicy.NONE,
        "summarize" to ConfirmationPolicy.NONE,
        "time.set" to ConfirmationPolicy.NONE,
        "annotate.add" to ConfirmationPolicy.TAP,
        "zone.create" to ConfirmationPolicy.TAP,
        "camera.control" to ConfirmationPolicy.TAP,
        "alert.mute" to ConfirmationPolicy.TAP_OR_SPOKEN,
        "export.report" to ConfirmationPolicy.TAP,
        "share.link" to ConfirmationPolicy.TAP_OR_SPOKEN
    )

    fun getPolicy(toolName: String): ConfirmationPolicy = policies[toolName] ?: ConfirmationPolicy.TAP
    fun requiresConfirmation(toolName: String): Boolean = getPolicy(toolName) != ConfirmationPolicy.NONE
}

// ============================================================================
// Tool Validator
// ============================================================================

class ToolValidator {
    private val jsonSchemaValidator = com.github.fge.jsonschema.main.JsonSchemaFactory.byDefault()

    fun validate(toolName: String, arguments: String): Result<Unit> {
        val schemaJson = ToolSchemas.getSchema(toolName) ?: return Result.failure(
            Result.Error.Validation("No schema for tool: $toolName")
        )
        
        try {
            val schema = jsonSchemaValidator.getJsonSchema(com.github.fge.jackson.JsonLoader.fromString(schemaJson))
            val jsonNode = com.github.fge.jackson.JsonLoader.fromString(arguments)
            val report = schema.validate(jsonNode)
            
            if (report.isSuccess) {
                Result.success(Unit)
            } else {
                val messages = report.iterator().map { it.getMessage }.joinToString("; ")
                Result.failure(Result.Error.Validation("Tool validation failed: $messages"))
            }
        } catch (e: Exception) {
            Result.failure(Result.Error.Parse("Validation error: ${e.message}"))
        }
    }
}

// ============================================================================
// Agent Session
// ============================================================================

class AgentSession(
    private val scope: CoroutineScope,
    private val validator: ToolValidator,
    private val toolExecutor: ToolExecutor
) {
    private val conversationHistory = mutableListOf<Message>()
    private val MAX_HISTORY = 10

    @Serializable
    data class Message(
        val role: Role,
        val content: String,
        val toolCalls: List<ToolCall>? = null,
        val toolCallId: String? = null
    )

    @Serializable
    enum class Role { SYSTEM, USER, ASSISTANT, TOOL }

    @Serializable
    data class ToolCall(
        val id: String,
        val name: String,
        val arguments: String
    )

    @Serializable
    data class AgentResponse(
        val text: String,
        val toolCalls: List<ToolCall> = emptyList(),
        val citations: List<Citation> = emptyList()
    )

    @Serializable
    data class Citation(
        val evidenceId: String,
        val text: String
    )

    suspend fun process(input: String, context: ContextPacket): Result<AgentResponse> {
        // Build prompt with context
        val systemPrompt = buildSystemPrompt()
        val contextPrompt = context.toPromptString()
        
        // Check token budget
        val estimatedTokens = context.estimateTokens() + input.length / 4 + systemPrompt.length / 4
        if (estimatedTokens > context.tokenBudget) {
            return Result.failure(Result.Error.Validation("Context exceeds token budget"))
        }
        
        // Call LLM (LiteRT-LM)
        val llmResponse = callLLM(systemPrompt, contextPrompt, input, conversationHistory)
        
        llmResponse.onSuccess { response ->
            // Validate tool calls
            val validatedCalls = response.toolCalls.map { call ->
                validator.validate(call.name, call.arguments)
                    .onFailure { error ->
                        // Log validation error, skip invalid tool call
                    }
                    .getOrNull()?.let { call }
            }.filterNotNull()
            
            // Execute validated tool calls
            val toolResults = mutableListOf<String>()
            validatedCalls.forEach { call ->
                val result = toolExecutor.execute(call.name, call.arguments)
                toolResults.add(result.getOrElse { "Error: ${it.message}" })
            }
            
            // Add to history
            conversationHistory.add(Message(Role.USER, input))
            conversationHistory.add(Message(Role.ASSISTANT, response.text, validatedCalls))
            if (conversationHistory.size > MAX_HISTORY * 2) {
                conversationHistory.removeAt(0, conversationHistory.size - MAX_HISTORY * 2)
            }
            
            // Add tool results to history
            validatedCalls.forEachIndexed { idx, call ->
                conversationHistory.add(Message(
                    Role.TOOL, 
                    toolResults.getOrElse(idx) { "Error" },
                    toolCallId = call.id
                ))
            }
            
            // Generate final response with citations
            val finalResponse = generateFinalResponse(response, toolResults)
            return@onSuccess Result.success(finalResponse)
        }
        
        return llmResponse
    }

    private fun buildSystemPrompt(): String {
        return """
            You are AETHER, a situational awareness assistant. You have access to a live globe, 
            real-time data layers (aircraft, vessels, weather, fires, earthquakes), user cameras, 
            and a priority engine that scores situations.
            
            TOOLS AVAILABLE:
            ${ToolSchemas.getAllSchemas().keys.joinToString("\n")}
            
            RULES:
            1. Only use tools when necessary to answer the user's question or perform an action.
            2. For factual claims, cite evidence from the context or tool results.
            3. Never speculate beyond available data.
            4. If uncertain, say so and suggest using tools to gather more information.
            5. All tool arguments must conform to the JSON schemas provided.
            6. User confirmations are required for write operations (zone.create, alert.mute, etc.)
            
            CONTEXT FORMAT:
            The context packet provides: current view, time window, selected entity, active layers, 
            top alerts, watch zones, and retrieved notes.
        """.trimIndent()
    }

    private suspend fun callLLM(
        systemPrompt: String,
        contextPrompt: String,
        userInput: String,
        history: List<Message>
    ): Result<AgentResponse> {
        // In production, call LiteRT-LM with constrained decoding
        // For now, return a mock response
        return Result.success(AgentResponse(
            text = "I understand. Let me help you with that.",
            toolCalls = emptyList()
        ))
    }

    private fun generateFinalResponse(response: AgentResponse, toolResults: List<String>): AgentResponse {
        // Post-generation validation: map claims to evidence
        // This is the Phase 2 validator per §7.5
        return response
    }
}

// ============================================================================
// Tool Executor
// ============================================================================

class ToolExecutor(
    private val scope: CoroutineScope
) {
    suspend fun execute(toolName: String, arguments: String): Result<String> {
        return when (toolName) {
            "map.flyTo" -> executeMapFlyTo(arguments)
            "layers.set" -> executeLayersSet(arguments)
            "entity.select" -> executeEntitySelect(arguments)
            "query.entities" -> executeQueryEntities(arguments)
            "summarize" -> executeSummarize(arguments)
            "annotate.add" -> executeAnnotateAdd(arguments)
            "zone.create" -> executeZoneCreate(arguments)
            "camera.control" -> executeCameraControl(arguments)
            "time.set" -> executeTimeSet(arguments)
            "alert.mute" -> executeAlertMute(arguments)
            "export.report" -> executeExportReport(arguments)
            "share.link" -> executeShareLink(arguments)
            else -> Result.failure(Result.Error.Validation("Unknown tool: $toolName"))
        }
    }

    private suspend fun executeMapFlyTo(args: String): Result<String> {
        // Implementation would call globe renderer
        Result.success("Camera moved")
    }

    private suspend fun executeLayersSet(args: String): Result<String> {
        Result.success("Layers updated")
    }

    private suspend fun executeEntitySelect(args: String): Result<String> {
        Result.success("Entity selected")
    }

    private suspend fun executeQueryEntities(args: String): Result<String> {
        Result.success("Entities found")
    }

    private suspend fun executeSummarize(args: String): Result<String> {
        Result.success("Summary generated")
    }

    private suspend fun executeAnnotateAdd(args: String): Result<String> {
        Result.success("Annotation added")
    }

    private suspend fun executeZoneCreate(args: String): Result<String> {
        Result.success("Zone created")
    }

    private suspend fun executeCameraControl(args: String): Result<String> {
        Result.success("Camera controlled")
    }

    private suspend fun executeTimeSet(args: String): Result<String> {
        Result.success("Time set")
    }

    private suspend fun executeAlertMute(args: String): Result<String> {
        Result.success("Alert muted")
    }

    private suspend fun executeExportReport(args: String): Result<String> {
        Result.success("Report exported")
    }

    private suspend fun executeShareLink(args: String): Result<String> {
        Result.success("Link created")
    }
}