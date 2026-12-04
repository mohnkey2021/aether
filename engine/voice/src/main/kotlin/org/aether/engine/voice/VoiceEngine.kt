package org.aether.engine.voice

import android.content.Context
import android.media.AudioFormat
import android.media.AudioRecord
import android.media.MediaRecorder
import android.speech.RecognitionListener
import android.speech.RecognizerIntent
import android.speech.SpeechRecognizer
import android.speech.tts.TextToSpeech
import android.util.Log
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import kotlinx.datetime.Instant
import kotlinx.serialization.Serializable
import java.util.Locale
import java.util.concurrent.Executors

/**
 * Voice Engine per §9
 * - VAD → ASR → Intent Router
 * - Fast path: Deterministic command grammar (all tiers)
 * - Agent path: LiteRT-LM + FunctionGemma/Gemma (tier A/B)
 * - TTS with low-latency streaming
 */

// ============================================================================
// Voice State & Configuration
// ============================================================================

@Serializable
enum class VoiceTier {
    A,  // Flagship: ML Kit GenAI Speech / Gemma 4 E2B
    B,  // Mid: Parakeet + Kokoro / FunctionGemma 270M
    C   // Low: Android SpeechRecognizer / Command grammar only
}

@Serializable
data class VoiceConfig(
    val tier: VoiceTier = VoiceTier.B,
    val language: Locale = Locale.getDefault(),
    val sampleRate: Int = 16000,
    val vadThreshold: Float = 0.5f,
    val vadMinSpeechMs: Int = 250,
    val vadMaxSilenceMs: Int = 1000,
    val asrPartialTimeoutMs: Int = 300,
    val asrFinalTimeoutMs: Int = 5000,
    val ttsStreaming: Boolean = true,
    val wakeWordEnabled: Boolean = false,
    val wakeWord: String = "aether"
)

@Serializable
enum class VoiceState {
    IDLE,
    LISTENING,
    PROCESSING,
    SPEAKING,
    ERROR
}

@Serializable
data class VoiceResult(
    val text: String,
    val isFinal: Boolean,
    val confidence: Float,
    val timestamp: Instant,
    val alternatives: List<String> = emptyList()
)

@Serializable
data class TtsRequest(
    val text: String,
    val language: Locale = Locale.getDefault(),
    val priority: Int = 0,  // 0=normal, 1=high (alerts)
    val interruptible: Boolean = true
)

// ============================================================================
// Voice Activity Detection (Silero VAD)
// ============================================================================

class VoiceActivityDetector(
    private val config: VoiceConfig,
    private val scope: CoroutineScope
) {
    private var audioRecord: AudioRecord? = null
    private var isRunning = false
    private val vadChannel = Channel<VadEvent>(100)
    private val bufferSize = config.sampleRate / 10 // 100ms buffer

    @Serializable
    sealed class VadEvent {
        @Serializable
        data class SpeechStart(val timestamp: Instant) : VadEvent()
        @Serializable
        data class SpeechEnd(val timestamp: Instant, val audioData: ByteArray) : VadEvent()
        @Serializable
        data class VolumeLevel(val level: Float) : VadEvent()
    }

    fun start(): Result<Unit> {
        if (isRunning) return Result.success(Unit)
        
        val minBufferSize = AudioRecord.getMinBufferSize(
            config.sampleRate,
            AudioFormat.CHANNEL_IN_MONO,
            AudioFormat.ENCODING_PCM_16BIT
        )
        
        if (minBufferSize == AudioRecord.ERROR || minBufferSize == AudioRecord.ERROR_BAD_VALUE) {
            return Result.failure(Result.Error.Io("Invalid audio configuration"))
        }
        
        audioRecord = AudioRecord(
            MediaRecorder.AudioSource.VOICE_RECOGNITION,
            config.sampleRate,
            AudioFormat.CHANNEL_IN_MONO,
            AudioFormat.ENCODING_PCM_16BIT,
            max(minBufferSize, bufferSize * 2)
        )
        
        try {
            audioRecord?.startRecording()
            isRunning = true
            
            scope.launch(Dispatchers.IO) {
                val buffer = ShortArray(bufferSize)
                var speechBuffer = mutableListOf<Short>()
                var inSpeech = false
                var silenceStart: Long = 0
                
                while (isRunning) {
                    val read = audioRecord?.read(buffer, 0, bufferSize) ?: 0
                    if (read > 0) {
                        val level = computeRms(buffer, read)
                        vadChannel.trySend(VadEvent.VolumeLevel(level))
                        
                        val isSpeech = level > config.vadThreshold
                        
                        if (isSpeech && !inSpeech) {
                            // Speech start
                            inSpeech = true
                            speechBuffer.clear()
                            vadChannel.trySend(VadEvent.SpeechStart(Instant.now()))
                        } else if (!isSpeech && inSpeech) {
                            // Potential speech end
                            if (silenceStart == 0) {
                                silenceStart = System.currentTimeMillis()
                            } else if (System.currentTimeMillis() - silenceStart > config.vadMaxSilenceMs) {
                                // Confirm speech end
                                inSpeech = false
                                silenceStart = 0
                                val audioData = speechBuffer.toShortArray().toByteArray()
                                if (speechBuffer.size * 1000 / config.sampleRate >= config.vadMinSpeechMs) {
                                    vadChannel.trySend(VadEvent.SpeechEnd(Instant.now(), audioData))
                                }
                                speechBuffer.clear()
                            }
                        } else if (isSpeech && inSpeech) {
                            // Continuing speech
                            silenceStart = 0
                            speechBuffer.addAll(buffer.sliceArray(0 until read))
                        }
                    }
                }
            }
            
            Result.success(Unit)
        } catch (e: Exception) {
            stop()
            Result.failure(Result.Error.Io("Failed to start VAD: ${e.message}"))
        }
    }

    fun stop() {
        isRunning = false
        audioRecord?.stop()
        audioRecord?.release()
        audioRecord = null
        vadChannel.close()
    }

    fun getVadFlow() = vadChannel.receiveAsFlow()

    private fun computeRms(buffer: ShortArray, length: Int): Float {
        var sum = 0L
        for (i in 0 until length) {
            sum += (buffer[i].toLong() * buffer[i].toLong())
        }
        return kotlin.math.sqrt(sum.toDouble() / length).toFloat() / 32768.0f
    }
}

// ============================================================================
// ASR (Automatic Speech Recognition)
// ============================================================================

interface AsrEngine {
    suspend fun startListening(): Result<Unit>
    fun stopListening()
    fun getResults(): StateFlow<VoiceResult>
    fun cancel()
}

class AndroidSpeechRecognizerEngine(
    private val context: Context,
    private val config: VoiceConfig,
    private val scope: CoroutineScope
) : AsrEngine {
    private var recognizer: SpeechRecognizer? = null
    private val _results = MutableStateFlow<VoiceResult>(
        VoiceResult("", false, 0f, Instant.now())
    )
    override val results: StateFlow<VoiceResult> = _results
    private var isListening = false

    override suspend fun startListening(): Result<Unit> {
        if (isListening) return Result.success(Unit)
        
        recognizer = SpeechRecognizer.createSpeechRecognizer(context)
        recognizer?.setRecognitionListener(object : RecognitionListener {
            override fun onReadyForSpeech(params: Bundle?) {}
            
            override fun onBeginningOfSpeech() {
                _results.value = _results.value.copy(isFinal = false)
            }
            
            override fun onRmsChanged(rmsdB: Float) {}
            
            override fun onBufferReceived(buffer: ByteArray?) {}
            
            override fun onEndOfSpeech() {}
            
            override fun onError(error: Int) {
                val errorMsg = when (error) {
                    SpeechRecognizer.ERROR_NETWORK_TIMEOUT -> "Network timeout"
                    SpeechRecognizer.ERROR_NETWORK -> "Network error"
                    SpeechRecognizer.ERROR_AUDIO -> "Audio recording error"
                    SpeechRecognizer.ERROR_SERVER -> "Server error"
                    SpeechRecognizer.ERROR_CLIENT -> "Client error"
                    SpeechRecognizer.ERROR_SPEECH_TIMEOUT -> "Speech timeout"
                    SpeechRecognizer.ERROR_NO_MATCH -> "No match"
                    SpeechRecognizer.ERROR_RECOGNIZER_BUSY -> "Recognizer busy"
                    SpeechRecognizer.ERROR_INSUFFICIENT_PERMISSIONS -> "Insufficient permissions"
                    else -> "Unknown error $error"
                }
                _results.value = VoiceResult("", true, 0f, Instant.now(), emptyList())
                isListening = false
            }
            
            override fun onResults(results: Bundle) {
                val matches = results.getStringArrayList(SpeechRecognizer.RESULTS_RECOGNITION) ?: emptyList()
                if (matches.isNotEmpty()) {
                    _results.value = VoiceResult(
                        text = matches[0],
                        isFinal = true,
                        confidence = 1.0f,
                        timestamp = Instant.now(),
                        alternatives = matches.drop(1)
                    )
                }
                isListening = false
            }
            
            override fun onPartialResults(partialResults: Bundle) {
                val matches = partialResults.getStringArrayList(SpeechRecognizer.RESULTS_RECOGNITION) ?: emptyList()
                if (matches.isNotEmpty()) {
                    _results.value = VoiceResult(
                        text = matches[0],
                        isFinal = false,
                        confidence = 0.5f,
                        timestamp = Instant.now()
                    )
                }
            }
            
            override fun onEvent(eventType: Int, params: Bundle?) {}
        })
        
        val intent = Intent(RecognizerIntent.ACTION_RECOGNIZE_SPEECH).apply {
            putExtra(RecognizerIntent.EXTRA_LANGUAGE_MODEL, RecognizerIntent.LANGUAGE_MODEL_FREE_FORM)
            putExtra(RecognizerIntent.EXTRA_LANGUAGE, config.language.toLanguageTag())
            putExtra(RecognizerIntent.EXTRA_PARTIAL_RESULTS, true)
            putExtra(RecognizerIntent.EXTRA_MAX_RESULTS, 3)
        }
        
        try {
            recognizer?.startListening(intent)
            isListening = true
            Result.success(Unit)
        } catch (e: Exception) {
            Result.failure(Result.Error.Io("Failed to start ASR: ${e.message}"))
        }
    }

    override fun stopListening() {
        recognizer?.stopListening()
        isListening = false
    }

    override fun cancel() {
        recognizer?.cancel()
        isListening = false
    }
}

/**
 * On-device ASR with LiteRT (Parakeet for tier B, ML Kit GenAI for tier A)
 */
class OnDeviceAsrEngine(
    private val config: VoiceConfig,
    private val scope: CoroutineScope
) : AsrEngine {
    private val _results = MutableStateFlow<VoiceResult>(
        VoiceResult("", false, 0f, Instant.now())
    )
    override val results: StateFlow<VoiceResult> = _results

    override suspend fun startListening(): Result<Unit> {
        // Load LiteRT model based on tier
        when (config.tier) {
            VoiceTier.A -> loadMlKitGenAi()
            VoiceTier.B -> loadParakeet()
            VoiceTier.C -> return Result.failure(Result.Error.Validation("Tier C uses Android SpeechRecognizer"))
        }
        Result.success(Unit)
    }

    private fun loadMlKitGenAi() {
        // ML Kit GenAI Speech - streams partial results
    }

    private fun loadParakeet() {
        // Parakeet ASR model via LiteRT
    }

    override fun stopListening() {
        // Stop inference
    }

    override fun cancel() {
        // Cancel inference
    }
}

// ============================================================================
// Intent Router
// ============================================================================

class IntentRouter(
    private val scope: CoroutineScope
) {
    @Serializable
    data class Intent(
        val name: String,
        val confidence: Float,
        val slots: Map<String, String>,
        val isCommandGrammar: Boolean
    )

    @Serializable
    sealed class RouteResult {
        @Serializable
        data class FastPath(val intent: Intent, val toolCall: String) : RouteResult()
        @Serializable
        data class AgentPath(val text: String) : RouteResult()
        @Serializable
        data class Unknown(val text: String) : RouteResult()
    }

    private val commandGrammar = buildCommandGrammar()

    fun route(text: String, context: org.aether.engine.agent.ContextPacket): RouteResult {
        val normalized = text.lowercase().trim()
        
        // Try command grammar first (fast path)
        val grammarMatch = matchCommandGrammar(normalized)
        if (grammarMatch != null) {
            return RouteResult.FastPath(
                Intent(grammarMatch.name, 0.95f, grammarMatch.slots, true),
                grammarMatch.toolCall
            )
        }
        
        // Check if should go to agent
        if (shouldUseAgent(normalized)) {
            return RouteResult.AgentPath(text)
        }
        
        return RouteResult.Unknown(text)
    }

    private fun matchCommandGrammar(text: String): GrammarMatch? {
        val patterns = listOf(
            // Map navigation
            "fly to (.+)" to "map.flyTo" to mapOf("query" to "(.+)"),
            "go to (.+)" to "map.flyTo" to mapOf("query" to "(.+)"),
            "show me (.+)" to "query.entities" to mapOf("filter" to "(.+)"),
            "center on (.+)" to "map.flyTo" to mapOf("query" to "(.+)"),
            
            // Layers
            "turn on (.+) layer" to "layers.set" to mapOf("layer" to "(.+)", "visible" to "true"),
            "turn off (.+) layer" to "layers.set" to mapOf("layer" to "(.+)", "visible" to "false"),
            "show (.+) layer" to "layers.set" to mapOf("layer" to "(.+)", "visible" to "true"),
            "hide (.+) layer" to "layers.set" to mapOf("layer" to "(.+)", "visible" to "false"),
            
            // Alerts
            "mute alerts for (.+) minutes" to "alert.mute" to mapOf("zone" to "current", "duration" to "(\\d+)"),
            "mute (.+) zone" to "alert.mute" to mapOf("zone" to "(.+)", "duration" to "60"),
            "unmute (.+) zone" to "alert.mute" to mapOf("zone" to "(.+)", "duration" to "0"),
            
            // Time
            "go back (.+) minutes" to "time.set" to mapOf("relative" to "-(\\d+)"),
            "go forward (.+) minutes" to "time.set" to mapOf("relative" to "+(\\d+)"),
            "show me (.+) ago" to "time.set" to mapOf("relative" to "-(\\d+)"),
            "live mode" to "time.set" to mapOf("mode" to "live"),
            
            // Queries
            "what changed near (.+)" to "summarize" to mapOf("scope" to "(.+)"),
            "what's happening at (.+)" to "query.entities" to mapOf("location" to "(.+)"),
            "show fires near (.+)" to "query.entities" to mapOf("kind" to "fire", "location" to "(.+)"),
            "show aircraft near (.+)" to "query.entities" to mapOf("kind" to "aircraft", "location" to "(.+)"),
            
            // Entity selection
            "select (.+)" to "entity.select" to mapOf("entity" to "(.+)"),
            "follow (.+)" to "entity.select" to mapOf("entity" to "(.+)"),
            
            // Export/Share
            "export (.+)" to "export.report" to mapOf("scope" to "(.+)"),
            "share (.+)" to "share.link" to mapOf("target" to "(.+)"),
        )
        
        patterns.forEach { (pattern, tool, slots) ->
            val regex = pattern.toRegex(RegexOption.IGNORE_CASE)
            val match = regex.matchEntire(text)
            if (match != null) {
                val extractedSlots = mutableMapOf<String, String>()
                slots.forEach { (key, slotPattern) ->
                    val slotRegex = slotPattern.toRegex()
                    val slotMatch = slotRegex.find(text)
                    if (slotMatch != null) {
                        extractedSlots[key] = slotMatch.value
                    }
                }
                return GrammarMatch(tool, extractedSlots)
            }
        }
        return null
    }

    private fun shouldUseAgent(text: String): Boolean {
        // Complex queries go to agent
        val agentTriggers = listOf(
            "why", "explain", "compare", "analyze", "predict", "forecast",
            "summary", "briefing", "overview", "context", "background",
            "what if", "scenario", "simulate", "estimate"
        )
        return agentTriggers.any { text.contains(it) }
    }

    private fun buildCommandGrammar(): Map<String, String> {
        // Returns mapping of intent -> tool call template
        return mapOf(
            "map.flyTo" to "map.flyTo",
            "layers.set" to "layers.set",
            "query.entities" to "query.entities",
            "alert.mute" to "alert.mute",
            "time.set" to "time.set",
            "summarize" to "summarize",
            "entity.select" to "entity.select",
            "export.report" to "export.report",
            "share.link" to "share.link"
        )
    }

    private data class GrammarMatch(val name: String, val slots: Map<String, String>, val toolCall: String)
}

// ============================================================================
// TTS (Text-to-Speech)
// ============================================================================

class TtsEngine(
    private val context: Context,
    private val config: VoiceConfig,
    private val scope: CoroutineScope
) {
    private var tts: TextToSpeech? = null
    private val _state = MutableStateFlow<TtsState>(TtsState.IDLE)
    val state: StateFlow<TtsState> = _state
    private val utteranceQueue = Channel<TtsRequest>(50)

    @Serializable
    enum class TtsState { IDLE, PLAYING, PAUSED, ERROR }

    init {
        tts = TextToSpeech(context, { status ->
            if (status == TextToSpeech.SUCCESS) {
                tts?.setLanguage(config.language)
                tts?.setSpeechRate(1.0f)
                tts?.setPitch(1.0f)
            }
        })
        
        scope.launch {
            processQueue()
        }
    }

    fun speak(request: TtsRequest) {
        if (request.interruptible) {
            tts?.stop()
        }
        utteranceQueue.trySend(request)
    }

    fun stop() {
        tts?.stop()
        utteranceQueue.close()
    }

    private suspend fun processQueue() {
        for (request in utteranceQueue) {
            _state.value = TtsState.PLAYING
            val utteranceId = "utt_${System.currentTimeMillis()}"
            
            if (config.ttsStreaming && Build.VERSION.SDK_INT >= Build.VERSION_CODES.LOLLIPOP) {
                tts?.speak(request.text, TextToSpeech.QUEUE_ADD, null, utteranceId)
            } else {
                tts?.speak(request.text, TextToSpeech.QUEUE_ADD, null, utteranceId)
            }
            
            // Wait for completion (simplified)
            try {
                Thread.sleep((request.text.length * 50).toLong().coerceAtMost(10000))
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt()
            }
            
            _state.value = TtsState.IDLE
        }
    }
}

/**
 * On-device TTS (Kokoro / Piper) for tier A/B
 */
class OnDeviceTtsEngine(
    private val config: VoiceConfig,
    private val scope: CoroutineScope
) {
    // LiteRT model for Kokoro/Piper
    // Streams audio chunks for low latency
}

// ============================================================================
// Voice Pipeline Orchestrator
// ============================================================================

class VoicePipeline(
    private val context: Context,
    private val config: VoiceConfig,
    private val scope: CoroutineScope,
    private val agentSession: org.aether.engine.agent.AgentSession
) {
    private val vad = VoiceActivityDetector(config, scope)
    private val asr: AsrEngine = when (config.tier) {
        VoiceTier.A, VoiceTier.B -> OnDeviceAsrEngine(config, scope)
        VoiceTier.C -> AndroidSpeechRecognizerEngine(context, config, scope)
    }
    private val tts = TtsEngine(context, config, scope)
    private val intentRouter = IntentRouter(scope)
    private val _state = MutableStateFlow<VoiceState>(VoiceState.IDLE)
    val state: StateFlow<VoiceState> = _state
    private val _transcript = MutableStateFlow<String>("")
    val transcript: StateFlow<String> = _transcript

    fun start() {
        vad.start().onSuccess {
            _state.value = VoiceState.LISTENING
            listenLoop()
        }
    }

    fun stop() {
        vad.stop()
        asr.stopListening()
        tts.stop()
        _state.value = VoiceState.IDLE
    }

    private fun listenLoop() {
        scope.launch {
            vad.getVadFlow().collect { event ->
                when (event) {
                    is VoiceActivityDetector.VadEvent.SpeechStart -> {
                        _state.value = VoiceState.LISTENING
                        asr.startListening()
                    }
                    is VoiceActivityDetector.VadEvent.SpeechEnd -> {
                        _state.value = VoiceState.PROCESSING
                        asr.stopListening()
                        // Get final result
                        val result = asr.results.value
                        if (result.isFinal && result.text.isNotBlank()) {
                            processUserInput(result.text)
                        }
                    }
                    is VoiceActivityDetector.VadEvent.VolumeLevel -> {
                        // Update UI volume indicator
                    }
                }
            }
        }
    }

    private fun processUserInput(text: String) {
        _transcript.value = text
        
        // Build context packet
        val contextPacket = buildContextPacket()
        
        // Route intent
        val route = intentRouter.route(text, contextPacket)
        
        when (route) {
            is IntentRouter.RouteResult.FastPath -> {
                executeFastPath(route.intent, route.toolCall)
            }
            is IntentRouter.RouteResult.AgentPath -> {
                executeAgentPath(route.text, contextPacket)
            }
            is IntentRouter.RouteResult.Unknown -> {
                tts.speak(TtsRequest("I didn't understand that. Try saying 'show fires near me' or 'fly to New York'."))
            }
        }
    }

    private fun executeFastPath(intent: IntentRouter.Intent, toolCall: String) {
        // Execute tool directly
        val args = buildToolArgs(intent)
        scope.launch {
            val result = org.aether.engine.agent.ToolExecutor(scope).execute(toolCall, args)
            result.onSuccess { tts.speak(TtsRequest("Done")) }
                .onFailure { tts.speak(TtsRequest("Error: ${it.message}")) }
        }
    }

    private fun executeAgentPath(text: String, context: org.aether.engine.agent.ContextPacket) {
        scope.launch {
            val result = agentSession.process(text, context)
            result.onSuccess { response ->
                response.toolCalls.forEach { call ->
                    org.aether.engine.agent.ToolExecutor(scope).execute(call.name, call.arguments)
                }
                tts.speak(TtsRequest(response.text))
            }.onFailure { error ->
                tts.speak(TtsRequest("Error: ${error.message}"))
            }
        }
    }

    private fun buildContextPacket(): org.aether.engine.agent.ContextPacket {
        // Build from current app state
        return org.aether.engine.agent.ContextPacket()
    }

    private fun buildToolArgs(intent: IntentRouter.Intent): String {
        return intent.slots.toString() // Simplified
    }
}