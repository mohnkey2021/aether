package org.aether.engine.voice

import kotlinx.coroutines.CoroutineScope
import kotlinx.datetime.Instant
import kotlinx.serialization.Serializable
import org.aether.common.Result
import java.util.Locale

/**
 * Wake word detector using lightweight on-device model.
 * Supports "Aether" and custom wake words.
 */
class WakeWordDetector(
    private val modelPath: String,
    private val config: WakeWordConfig,
    private val scope: CoroutineScope
) {

    private var session: LiteRtSession? = null
    private val audioBuffer = ShortArray(config.windowSizeSamples)
    private var bufferIndex = 0
    private val detectionChannel = kotlinx.coroutines.channels.Channel<WakeWordEvent>(10)
    private var isRunning = false

    suspend fun initialize(): Result<Unit, WakeWordError> {
        return try {
            session = LiteRtSession.create(modelPath, config.modelOptions)
            Result.success(Unit)
        } catch (e: Exception) {
            Result.failure(WakeWordError.ModelLoadFailed(e.message ?: "Unknown"))
        }
    }

    fun start() {
        if (isRunning) return
        isRunning = true
        
        scope.launch(Dispatchers.IO) {
            // In production, connect to AudioRecord
            // For now, simulate
        }
    }

    fun stop() {
        isRunning = false
        detectionChannel.close()
    }

    fun getDetections() = detectionChannel.receiveAsFlow()

    fun processAudio(samples: ShortArray): List<WakeWordEvent> {
        val events = mutableListOf<WakeWordEvent>()
        
        for (sample in samples) {
            audioBuffer[bufferIndex] = sample
            bufferIndex = (bufferIndex + 1) % config.windowSizeSamples
            
            if (bufferIndex == 0) {
                // Run detection on full window
                val score = runDetection(audioBuffer)
                if (score > config.threshold) {
                    events.add(WakeWordEvent(
                        wakeWord = config.wakeWord,
                        confidence = score,
                        timestamp = Instant.now()
                    ))
                }
            }
        }
        
        events.forEach { detectionChannel.trySend(it) }
        return events
    }

    private fun runDetection(window: ShortArray): Float {
        // Convert to float
        val floatInput = FloatArray(window.size)
        for (i in window.indices) {
            floatInput[i] = window[i] / 32768.0f
        }
        
        // Run inference
        // val output = session?.run(mapOf("input" to floatInput))
        // return output?.getFloatArray("score")?.first() ?: 0.0f
        
        // Mock
        return 0.0f
    }

    fun shutdown() {
        stop()
        session?.close()
        session = null
    }
}

@Serializable
data class WakeWordConfig(
    val wakeWord: String = "aether",
    val sampleRate: Int = 16000,
    val windowSizeSamples: Int = 1600, // 100ms
    val threshold: Float = 0.7f,
    val cooldownMs: Int = 2000,
    val modelOptions: Map<String, String> = emptyMap()
)

@Serializable
data class WakeWordEvent(
    val wakeWord: String,
    val confidence: Float,
    val timestamp: Instant
)

sealed interface WakeWordError {
    data class ModelLoadFailed(val reason: String) : WakeWordError
    data class InferenceFailed(val reason: String) : WakeWordError
    data class NotInitialized : WakeWordError
}

/**
 * Enhanced command grammar with entity extraction and slot filling.
 */
class CommandGrammar(
    private val entityResolver: EntityResolver
) {

    @Serializable
    data class ParsedCommand(
        val intent: String,
        val confidence: Float,
        val slots: Map<String, SlotValue>,
        val rawText: String
    )

    @Serializable
    sealed class SlotValue {
        @Serializable
        data class Text(val value: String) : SlotValue()
        @Serializable
        data class Number(val value: Double) : SlotValue()
        @Serializable
        data class EntityRef(val entityId: String, val entityType: String) : SlotValue()
        @Serializable
        data class Location(val latitude: Double, val longitude: Double, val name: String?) : SlotValue()
        @Serializable
        data class Duration(val milliseconds: Long) : SlotValue()
        @Serializable
        data class Boolean(val value: Boolean) : SlotValue()
    }

    /**
     * Parse natural language command into structured intent with slots.
     */
    fun parse(text: String, context: org.aether.engine.agent.ContextPacket): ParsedCommand {
        val normalized = text.lowercase().trim()
        
        // Try each pattern in order of specificity
        val patterns = buildPatterns(context)
        
        for ((pattern, intent, slotExtractors) in patterns) {
            val regex = pattern.toRegex(RegexOption.IGNORE_CASE)
            val match = regex.matchEntire(normalized)
            if (match != null) {
                val slots = mutableMapOf<String, SlotValue>()
                
                slotExtractors.forEach { (slotName, extractor) ->
                    extractor(match, context)?.let { value ->
                        slots[slotName] = value
                    }
                }
                
                return ParsedCommand(
                    intent = intent,
                    confidence = 0.9f,
                    slots = slots,
                    rawText = text
                )
            }
        }
        
        // Fallback: entity-based parsing
        return parseEntityBased(normalized, context)
    }

    private fun buildPatterns(context: org.aether.engine.agent.ContextPacket): List<Triple<String, String, Map<String, (Regex.MatchResult, org.aether.engine.agent.ContextPacket) -> SlotValue?>>> {
        return listOf(
            // Map navigation with location
            "fly to (.+)" to "map.flyTo" to mapOf(
                "location" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    val query = match.groupValues[1]
                    resolveLocation(query, ctx)
                }
            ),
            "go to (.+)" to "map.flyTo" to mapOf(
                "location" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    val query = match.groupValues[1]
                    resolveLocation(query, ctx)
                }
            ),
            "center on (.+)" to "map.flyTo" to mapOf(
                "location" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    val query = match.groupValues[1]
                    resolveLocation(query, ctx)
                }
            ),
            "zoom (in|out)" to "map.flyTo" to mapOf(
                "zoom" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    SlotValue.Text(match.groupValues[1])
                }
            ),

            // Layer control
            "turn on (.+) layer" to "layers.set" to mapOf(
                "layer" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    SlotValue.Text(match.groupValues[1])
                },
                "visible" to { _, _ -> SlotValue.Boolean(true) }
            ),
            "turn off (.+) layer" to "layers.set" to mapOf(
                "layer" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    SlotValue.Text(match.groupValues[1])
                },
                "visible" to { _, _ -> SlotValue.Boolean(false) }
            ),
            "show (.+) layer" to "layers.set" to mapOf(
                "layer" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    SlotValue.Text(match.groupValues[1])
                },
                "visible" to { _, _ -> SlotValue.Boolean(true) }
            ),
            "hide (.+) layer" to "layers.set" to mapOf(
                "layer" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    SlotValue.Text(match.groupValues[1])
                },
                "visible" to { _, _ -> SlotValue.Boolean(false) }
            ),

            // Alert muting
            "mute alerts for (.+) minutes" to "alert.mute" to mapOf(
                "duration" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    SlotValue.Duration(match.groupValues[1].toLong() * 60 * 1000)
                },
                "zone" to { _, ctx: org.aether.engine.agent.ContextPacket ->
                    // Use current zone or selected
                    ctx.selectedEntity?.let { SlotValue.EntityRef(it.entityId, it.kind) } 
                        ?: SlotValue.Text("current")
                }
            ),
            "mute (.+) zone" to "alert.mute" to mapOf(
                "zone" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    resolveZone(match.groupValues[1], ctx)
                },
                "duration" to { _, _ -> SlotValue.Duration(60 * 60 * 1000) }
            ),
            "unmute (.+) zone" to "alert.mute" to mapOf(
                "zone" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    resolveZone(match.groupValues[1], ctx)
                },
                "duration" to { _, _ -> SlotValue.Duration(0) }
            ),

            // Time control
            "go back (.+) minutes" to "time.set" to mapOf(
                "relative" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    SlotValue.Text("-${match.groupValues[1]}")
                }
            ),
            "go forward (.+) minutes" to "time.set" to mapOf(
                "relative" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    SlotValue.Text("+${match.groupValues[1]}")
                }
            ),
            "show me (.+) ago" to "time.set" to mapOf(
                "relative" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    SlotValue.Text("-${match.groupValues[1]}")
                }
            ),
            "live mode" to "time.set" to mapOf(
                "mode" to { _, _ -> SlotValue.Text("live") }
            ),
            "pause time" to "time.set" to mapOf(
                "mode" to { _, _ -> SlotValue.Text("scrub") }
            ),

            // Queries
            "what changed near (.+)" to "summarize" to mapOf(
                "location" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    resolveLocation(match.groupValues[1], ctx)
                }
            ),
            "what's happening at (.+)" to "query.entities" to mapOf(
                "location" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    resolveLocation(match.groupValues[1], ctx)
                }
            ),
            "show fires near (.+)" to "query.entities" to mapOf(
                "kind" to { _, _ -> SlotValue.Text("fire") },
                "location" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    resolveLocation(match.groupValues[1], ctx)
                }
            ),
            "show aircraft near (.+)" to "query.entities" to mapOf(
                "kind" to { _, _ -> SlotValue.Text("aircraft") },
                "location" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    resolveLocation(match.groupValues[1], ctx)
                }
            ),
            "show vessels near (.+)" to "query.entities" to mapOf(
                "kind" to { _, _ -> SlotValue.Text("vessel") },
                "location" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    resolveLocation(match.groupValues[1], ctx)
                }
            ),
            "show weather near (.+)" to "query.entities" to mapOf(
                "kind" to { _, _ -> SlotValue.Text("weather") },
                "location" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    resolveLocation(match.groupValues[1], ctx)
                }
            ),

            // Entity selection
            "select (.+)" to "entity.select" to mapOf(
                "entity" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    resolveEntity(match.groupValues[1], ctx)
                }
            ),
            "follow (.+)" to "entity.select" to mapOf(
                "entity" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    resolveEntity(match.groupValues[1], ctx)
                }
            ),

            // Export/Share
            "export (.+)" to "export.report" to mapOf(
                "scope" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    SlotValue.Text(match.groupValues[1])
                }
            ),
            "share (.+)" to "share.link" to mapOf(
                "target" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    SlotValue.Text(match.groupValues[1])
                }
            ),

            // Zone creation
            "create zone (.+)" to "zone.create" to mapOf(
                "name" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    SlotValue.Text(match.groupValues[1])
                }
            ),
            "add zone (.+)" to "zone.create" to mapOf(
                "name" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    SlotValue.Text(match.groupValues[1])
                }
            ),

            // Camera control
            "camera (.+)" to "camera.control" to mapOf(
                "action" to { match: Regex.MatchResult, ctx: org.aether.engine.agent.ContextPacket ->
                    SlotValue.Text(match.groupValues[1])
                }
            ),
        )
    }

    private fun parseEntityBased(text: String, context: org.aether.engine.agent.ContextPacket): ParsedCommand {
        // Try to extract entities from text
        val entities = entityResolver.extractEntities(text, context)
        
        if (entities.isNotEmpty()) {
            // Heuristic: if entity is aircraft/vessel, likely want to select/follow
            val firstEntity = entities.first()
            val intent = when (firstEntity.type) {
                "aircraft", "vessel" -> "entity.select"
                "zone" -> "summarize"
                else -> "query.entities"
            }
            
            return ParsedCommand(
                intent = intent,
                confidence = 0.6f,
                slots = mapOf("entity" to SlotValue.EntityRef(firstEntity.id, firstEntity.type)),
                rawText = text
            )
        }
        
        return ParsedCommand(
            intent = "unknown",
            confidence = 0.1f,
            slots = emptyMap(),
            rawText = text
        )
    }

    private fun resolveLocation(query: String, context: org.aether.engine.agent.ContextPacket): SlotValue? {
        // Try to resolve to coordinates
        // Could be: "San Francisco", "SFO", "airport", "me", "here", coordinates
        return when {
            query.contains("me") || query.contains("here") -> {
                context.viewCenter?.let { SlotValue.Location(it.latitude, it.longitude, "current location") }
            }
            query.matches(Regex("\\d+\\.?\\d*\\s*[°,]\\s*-?\\d+\\.?\\d*")) -> {
                // Coordinates
                val parts = query.split(Regex("[°,]")).map { it.trim().toDoubleOrNull() }.filterNotNull()
                if (parts.size >= 2) SlotValue.Location(parts[0], parts[1], query) else null
            }
            else -> {
                // Named location - would geocode
                SlotValue.Text(query)
            }
        }
    }

    private fun resolveZone(query: String, context: org.aether.engine.agent.ContextPacket): SlotValue {
        // Try to find zone by name
        val zone = context.zones.find { it.name.lowercase().contains(query.lowercase()) }
        return zone?.let { SlotValue.EntityRef(it.zoneId, "zone") } ?: SlotValue.Text(query)
    }

    private fun resolveEntity(query: String, context: org.aether.engine.agent.ContextPacket): SlotValue {
        // Try selected entity first
        if (context.selectedEntity != null) {
            return SlotValue.EntityRef(context.selectedEntity!!.entityId, context.selectedEntity!!.kind)
        }
        // Try to find by callsign/id in text
        return SlotValue.Text(query)
    }
}

interface EntityResolver {
    data class Entity(
        val id: String,
        val type: String,
        val name: String
    )
    fun extractEntities(text: String, context: org.aether.engine.agent.ContextPacket): List<Entity>
}