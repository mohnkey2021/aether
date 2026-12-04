package org.aether.engine.voice

import kotlinx.coroutines.runBlocking
import kotlinx.datetime.Instant
import kotlinx.serialization.json.Json
import org.aether.common.Result
import org.aether.common.geo.Wgs84Point
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class VoiceEngineTest {

    private val json = Json { ignoreUnknownKeys = true }

    @Test
    fun testVoiceConfigSerialization() {
        val config = VoiceConfig(
            tier = VoiceTier.B,
            language = java.util.Locale.US,
            sampleRate = 16000,
            vadThreshold = 0.5f,
            vadMinSpeechMs = 250,
            vadMaxSilenceMs = 1000,
            wakeWordEnabled = true,
            wakeWord = "aether"
        )

        val jsonStr = json.encodeToString(config)
        val decoded = json.decodeFromString<VoiceConfig>(jsonStr)
        
        assertEquals(config.tier, decoded.tier)
        assertEquals(config.sampleRate, decoded.sampleRate)
        assertEquals(config.vadThreshold, decoded.vadThreshold)
        assertEquals(config.wakeWord, decoded.wakeWord)
    }

    @Test
    fun testVoiceResultSerialization() {
        val result = VoiceResult(
            text = "show fires near me",
            isFinal = true,
            confidence = 0.95f,
            timestamp = Instant.now(),
            alternatives = listOf("show fires near here", "show fares near me")
        )

        val jsonStr = json.encodeToString(result)
        val decoded = json.decodeFromString<VoiceResult>(jsonStr)
        
        assertEquals(result.text, decoded.text)
        assertEquals(result.isFinal, decoded.isFinal)
        assertEquals(result.confidence, decoded.confidence)
        assertEquals(result.alternatives, decoded.alternatives)
    }

    @Test
    fun testTtsRequestSerialization() {
        val request = TtsRequest(
            text = "Aircraft UAL123 is at 35000 feet",
            language = java.util.Locale.US,
            priority = 1,
            interruptible = true
        )

        val jsonStr = json.encodeToString(request)
        val decoded = json.decodeFromString<TtsRequest>(jsonStr)
        
        assertEquals(request.text, decoded.text)
        assertEquals(request.priority, decoded.priority)
        assertEquals(request.interruptible, decoded.interruptible)
    }

    @Test
    fun testVoiceStateEnum() {
        assertEquals(VoiceState.IDLE, VoiceState.valueOf("IDLE"))
        assertEquals(VoiceState.LISTENING, VoiceState.valueOf("LISTENING"))
        assertEquals(VoiceState.PROCESSING, VoiceState.valueOf("PROCESSING"))
        assertEquals(VoiceState.SPEAKING, VoiceState.valueOf("SPEAKING"))
        assertEquals(VoiceState.ERROR, VoiceState.valueOf("ERROR"))
    }

    @Test
    fun testVoiceTierEnum() {
        assertEquals(VoiceTier.A, VoiceTier.valueOf("A"))
        assertEquals(VoiceTier.B, VoiceTier.valueOf("B"))
        assertEquals(VoiceTier.C, VoiceTier.valueOf("C"))
    }
}

class IntentRouterTest {

    private val router = IntentRouter(kotlinx.coroutines.CoroutineScope(kotlinx.coroutines.Dispatchers.IO))
    private val context = org.aether.engine.agent.ContextPacket(
        timestamp = Instant.now(),
        viewCenter = Wgs84Point(37.7749, -122.4194, 1000.0),
        selectedEntity = org.aether.engine.agent.ContextPacket.SelectedEntity(
            entityId = "entity-123",
            kind = "aircraft",
            position = Wgs84Point(37.7749, -122.4194, 10000.0),
            attributes = mapOf("callsign" to "UAL123")
        ),
        zones = listOf(
            org.aether.engine.agent.ContextPacket.ZoneSummary(
                zoneId = "zone-1",
                name = "SFO Approach",
                currentTier = "ELEVATED",
                alertCount = 2
            )
        )
    )

    @Test
    fun testMapNavigationCommands() {
        val commands = listOf(
            "fly to San Francisco",
            "go to New York",
            "center on London",
            "show me Paris"
        )

        commands.forEach { cmd ->
            val result = router.route(cmd, context)
            assertTrue(result is IntentRouter.RouteResult.FastPath, "Command '$cmd' should be fast path")
            val fastPath = result as IntentRouter.RouteResult.FastPath
            assertEquals("map.flyTo", fastPath.toolCall)
        }
    }

    @Test
    fun testLayerControlCommands() {
        val commands = listOf(
            "turn on adsb layer",
            "turn off weather layer",
            "show fire layer",
            "hide satellite layer"
        )

        commands.forEach { cmd ->
            val result = router.route(cmd, context)
            assertTrue(result is IntentRouter.RouteResult.FastPath, "Command '$cmd' should be fast path")
            val fastPath = result as IntentRouter.RouteResult.FastPath
            assertEquals("layers.set", fastPath.toolCall)
        }
    }

    @Test
    fun testAlertMuteCommands() {
        val commands = listOf(
            "mute alerts for 30 minutes",
            "mute SFO Approach zone",
            "unmute zone 1"
        )

        commands.forEach { cmd ->
            val result = router.route(cmd, context)
            assertTrue(result is IntentRouter.RouteResult.FastPath, "Command '$cmd' should be fast path")
            val fastPath = result as IntentRouter.RouteResult.FastPath
            assertEquals("alert.mute", fastPath.toolCall)
        }
    }

    @Test
    fun testTimeControlCommands() {
        val commands = listOf(
            "go back 10 minutes",
            "go forward 5 minutes",
            "show me 1 hour ago",
            "live mode",
            "pause time"
        )

        commands.forEach { cmd ->
            val result = router.route(cmd, context)
            assertTrue(result is IntentRouter.RouteResult.FastPath, "Command '$cmd' should be fast path")
            val fastPath = result as IntentRouter.RouteResult.FastPath
            assertEquals("time.set", fastPath.toolCall)
        }
    }

    @Test
    fun testQueryCommands() {
        val commands = listOf(
            "what changed near me",
            "what's happening at SFO",
            "show fires near San Francisco",
            "show aircraft near me",
            "show vessels near London"
        )

        commands.forEach { cmd ->
            val result = router.route(cmd, context)
            assertTrue(result is IntentRouter.RouteResult.FastPath, "Command '$cmd' should be fast path")
        }
    }

    @Test
    fun testEntitySelectionCommands() {
        val commands = listOf(
            "select UAL123",
            "follow that aircraft"
        )

        commands.forEach { cmd ->
            val result = router.route(cmd, context)
            assertTrue(result is IntentRouter.RouteResult.FastPath, "Command '$cmd' should be fast path")
            val fastPath = result as IntentRouter.RouteResult.FastPath
            assertEquals("entity.select", fastPath.toolCall)
        }
    }

    @Test
    fun testExportShareCommands() {
        val commands = listOf(
            "export current view",
            "share this alert"
        )

        commands.forEach { cmd ->
            val result = router.route(cmd, context)
            assertTrue(result is IntentRouter.RouteResult.FastPath, "Command '$cmd' should be fast path")
        }
    }

    @Test
    fun testAgentPathCommands() {
        val commands = listOf(
            "why is this aircraft holding",
            "explain the fire situation",
            "compare these two zones",
            "analyze the traffic pattern",
            "predict the weather impact",
            "give me a briefing"
        )

        commands.forEach { cmd ->
            val result = router.route(cmd, context)
            assertTrue(result is IntentRouter.RouteResult.AgentPath, "Command '$cmd' should be agent path")
        }
    }

    @Test
    fun testUnknownCommands() {
        val commands = listOf(
            "asdfghjkl",
            "random nonsense words",
            "xyz123"
        )

        commands.forEach { cmd ->
            val result = router.route(cmd, context)
            assertTrue(result is IntentRouter.RouteResult.Unknown, "Command '$cmd' should be unknown")
        }
    }
}

class CommandGrammarTest {

    private val grammar = CommandGrammar(object : CommandGrammar.EntityResolver {
        override fun extractEntities(text: String, context: org.aether.engine.agent.ContextPacket): List<CommandGrammar.EntityResolver.Entity> {
            return emptyList()
        }
    })

    private val context = org.aether.engine.agent.ContextPacket(
        timestamp = Instant.now(),
        viewCenter = Wgs84Point(37.7749, -122.4194, 1000.0),
        selectedEntity = org.aether.engine.agent.ContextPacket.SelectedEntity(
            entityId = "entity-123",
            kind = "aircraft",
            position = Wgs84Point(37.7749, -122.4194, 10000.0),
            attributes = mapOf("callsign" to "UAL123")
        ),
        zones = listOf(
            org.aether.engine.agent.ContextPacket.ZoneSummary(
                zoneId = "zone-1",
                name = "SFO Approach",
                currentTier = "ELEVATED",
                alertCount = 2
            )
        )
    )

    @Test
    fun testParseWithSlots() {
        val result = grammar.parse("fly to San Francisco", context)
        
        assertEquals("map.flyTo", result.intent)
        assertTrue(result.confidence > 0.5f)
        assertTrue(result.slots.containsKey("location"))
    }

    @Test
    fun testParseLayerCommand() {
        val result = grammar.parse("turn on weather layer", context)
        
        assertEquals("layers.set", result.intent)
        assertTrue(result.slots.containsKey("layer"))
        assertTrue(result.slots.containsKey("visible"))
        
        val visible = result.slots["visible"] as CommandGrammar.SlotValue.Boolean
        assertTrue(visible.value)
    }

    @Test
    fun testParseAlertMute() {
        val result = grammar.parse("mute alerts for 30 minutes", context)
        
        assertEquals("alert.mute", result.intent)
        assertTrue(result.slots.containsKey("duration"))
        assertTrue(result.slots.containsKey("zone"))
    }

    @Test
    fun testParseTimeCommand() {
        val result = grammar.parse("go back 10 minutes", context)
        
        assertEquals("time.set", result.intent)
        assertTrue(result.slots.containsKey("relative"))
        
        val relative = result.slots["relative"] as CommandGrammar.SlotValue.Text
        assertEquals("-10", relative.value)
    }

    @Test
    fun testParseEntitySelection() {
        val result = grammar.parse("select UAL123", context)
        
        assertEquals("entity.select", result.intent)
        assertTrue(result.slots.containsKey("entity"))
    }

    @Test
    fun testParseZoneMute() {
        val result = grammar.parse("mute SFO Approach zone", context)
        
        assertEquals("alert.mute", result.intent)
        assertTrue(result.slots.containsKey("zone"))
    }
}

class SileroVadTest {

    @Test
    fun testVadConfig() {
        val config = SileroVadConfig(
            sampleRate = 16000,
            windowSizeSamples = 512,
            threshold = 0.5f,
            minSpeechFrames = 8,
            maxSilenceFrames = 32
        )

        assertEquals(16000, config.sampleRate)
        assertEquals(512, config.windowSizeSamples)
        assertEquals(0.5f, config.threshold)
    }
}

class OnDeviceModelsTest {

    @Test
    fun testAsrConfig() {
        val config = OnDeviceAsrConfig(
            modelType = OnDeviceAsrConfig.ModelType.PARAKEET,
            sampleRate = 16000,
            language = java.util.Locale.US
        )

        assertEquals(OnDeviceAsrConfig.ModelType.PARAKEET, config.modelType)
        assertEquals(16000, config.sampleRate)
    }

    @Test
    fun testTtsConfig() {
        val config = OnDeviceTtsConfig(
            modelType = OnDeviceTtsConfig.TtsModelType.KOKORO,
            sampleRate = 24000,
            language = java.util.Locale.US,
            defaultSpeed = 1.0f
        )

        assertEquals(OnDeviceTtsConfig.TtsModelType.KOKORO, config.modelType)
        assertEquals(24000, config.sampleRate)
        assertEquals(1.0f, config.defaultSpeed)
    }
}

class WakeWordTest {

    @Test
    fun testWakeWordConfig() {
        val config = WakeWordConfig(
            wakeWord = "aether",
            sampleRate = 16000,
            threshold = 0.7f,
            cooldownMs = 2000
        )

        assertEquals("aether", config.wakeWord)
        assertEquals(0.7f, config.threshold)
    }
}