package org.aether.engine.voice

import kotlinx.coroutines.CoroutineScope
import kotlinx.datetime.Instant
import kotlinx.serialization.Serializable
import org.aether.common.Result
import java.util.Locale

/**
 * On-device ASR engine using LiteRT models.
 * Supports Parakeet (tier B) and ML Kit GenAI (tier A).
 */
class OnDeviceAsrEngine(
    private val modelPath: String,
    private val config: OnDeviceAsrConfig,
    private val scope: CoroutineScope
) : AsrEngine {

    private var session: LiteRtSession? = null
    private val _results = MutableStateFlow<VoiceResult>(
        VoiceResult("", false, 0f, Instant.now())
    )
    override val results: StateFlow<VoiceResult> = _results
    private var isListening = false
    private val audioBuffer = mutableListOf<Short>()
    private val silenceDetector = SilenceDetector(config.silenceThresholdMs)

    override suspend fun startListening(): Result<Unit, AsrError> {
        if (isListening) return Result.success(Unit)
        
        return try {
            session = LiteRtSession.create(modelPath, config.modelOptions)
            isListening = true
            audioBuffer.clear()
            silenceDetector.reset()
            
            // Start audio capture in background
            scope.launch(Dispatchers.IO) {
                captureAudioLoop()
            }
            
            Result.success(Unit)
        } catch (e: Exception) {
            Result.failure(AsrError.ModelLoadFailed(e.message ?: "Unknown"))
        }
    }

    override fun stopListening() {
        isListening = false
        // Process remaining buffer for final result
        if (audioBuffer.isNotEmpty()) {
            processFinal()
        }
    }

    override fun cancel() {
        isListening = false
        audioBuffer.clear()
    }

    private fun captureAudioLoop() {
        // In production, this would use AudioRecord to capture audio
        // and feed to the model for streaming inference
        // For now, simulate with mock
    }

    private fun processFinal() {
        // Run final inference on accumulated audio
        // val result = session?.run(mapOf("audio" to audioBuffer.toShortArray()))
        // Parse and emit result
        _results.value = VoiceResult(
            text = "Mock transcription result",
            isFinal = true,
            confidence = 0.9f,
            timestamp = Instant.now()
        )
    }

    fun shutdown() {
        stopListening()
        session?.close()
        session = null
    }
}

@Serializable
data class OnDeviceAsrConfig(
    val modelType: ModelType = ModelType.PARAKEET,
    val sampleRate: Int = 16000,
    val chunkSizeMs: Int = 100,
    val silenceThresholdMs: Int = 1000,
    val language: Locale = Locale.getDefault(),
    val enablePartialResults: Boolean = true,
    val partialTimeoutMs: Int = 300,
    val modelOptions: Map<String, String> = emptyMap()
)

enum class ModelType {
    PARAKEET,      // NVIDIA Parakeet - fast, accurate
    ML_KIT_GENAI,  // ML Kit GenAI Speech - streaming
    WHISPER_TINY,  // Whisper tiny - multilingual
    MOONSHINE      // Moonshine - very fast
}

sealed interface AsrError {
    data class ModelLoadFailed(val reason: String) : AsrError
    data class InferenceFailed(val reason: String) : AsrError
    data class AudioError(val reason: String) : AsrError
    data class NotInitialized : AsrError
}

/**
 * Silence detector for endpointing.
 */
class SilenceDetector(private val thresholdMs: Int) {
    private var lastSpeechTime: Long = 0
    private var inSpeech = false

    fun update(isSpeech: Boolean) {
        val now = System.currentTimeMillis()
        if (isSpeech) {
            lastSpeechTime = now
            inSpeech = true
        }
    }

    fun isSilenceTimeout(): Boolean {
        if (!inSpeech) return false
        return System.currentTimeMillis() - lastSpeechTime > thresholdMs
    }

    fun reset() {
        lastSpeechTime = 0
        inSpeech = false
    }
}

/**
 * On-device TTS engine using LiteRT models.
 * Supports Kokoro (tier A/B) and Piper (tier B/C).
 */
class OnDeviceTtsEngine(
    private val modelPath: String,
    private val config: OnDeviceTtsConfig,
    private val scope: CoroutineScope
) {

    private var session: LiteRtSession? = null
    private val _state = MutableStateFlow<TtsState>(TtsState.IDLE)
    val state: StateFlow<TtsState> = _state
    private val utteranceQueue = kotlinx.coroutines.channels.Channel<TtsRequest>(50)
    private var speakerEmbedding: FloatArray? = null

    init {
        scope.launch { processQueue() }
    }

    suspend fun initialize(): Result<Unit, TtsError> {
        return try {
            session = LiteRtSession.create(modelPath, config.modelOptions)
            
            // Load speaker embedding if provided
            config.speakerEmbeddingPath?.let { path ->
                speakerEmbedding = loadSpeakerEmbedding(path)
            }
            
            Result.success(Unit)
        } catch (e: Exception) {
            Result.failure(TtsError.ModelLoadFailed(e.message ?: "Unknown"))
        }
    }

    fun speak(request: TtsRequest) {
        utteranceQueue.trySend(request)
    }

    fun stop() {
        _state.value = TtsState.IDLE
        utteranceQueue.close()
    }

    private suspend fun processQueue() {
        for (request in utteranceQueue) {
            _state.value = TtsState.PLAYING
            
            try {
                val audioChunks = synthesizeStreaming(request.text)
                playAudioChunks(audioChunks)
            } catch (e: Exception) {
                _state.value = TtsState.ERROR
            }
            
            _state.value = TtsState.IDLE
        }
    }

    private fun synthesizeStreaming(text: String): List<FloatArray> {
        // Split text into sentences for streaming
        val sentences = splitIntoSentences(text)
        val chunks = mutableListOf<FloatArray>()
        
        sentences.forEach { sentence ->
            // Run TTS inference for each sentence
            // val output = session?.run(mapOf("text" to sentence, "speaker" to speakerEmbedding))
            // chunks.add(output?.getFloatArray("audio") ?: floatArrayOf())
            
            // Mock: generate silence
            chunks.add(FloatArray(config.sampleRate)) // 1 second of silence
        }
        
        return chunks
    }

    private fun playAudioChunks(chunks: List<FloatArray>) {
        // Use AudioTrack to play chunks with low latency
        // In production, stream to AudioTrack in WRITE_STREAMING mode
    }

    private fun splitIntoSentences(text: String): List<String> {
        return text.split(Regex("(?<=[.!?])\\s+")).filter { it.isNotBlank() }
    }

    private fun loadSpeakerEmbedding(path: String): FloatArray {
        // Load .npy or binary file
        return FloatArray(256) // Mock
    }

    fun shutdown() {
        stop()
        session?.close()
        session = null
    }
}

@Serializable
data class OnDeviceTtsConfig(
    val modelType: TtsModelType = TtsModelType.KOKORO,
    val sampleRate: Int = 24000,
    val language: Locale = Locale.getDefault(),
    val defaultSpeed: Float = 1.0f,
    val speakerEmbeddingPath: String? = null,
    val modelOptions: Map<String, String> = emptyMap()
)

enum class TtsModelType {
    KOKORO,     // Kokoro - high quality, multi-speaker
    PIPER,      // Piper - fast, many voices
    VITS,       // VITS - high quality
    MATCHA_TTS  // Matcha-TTS - fast
}

@Serializable
enum class TtsState { IDLE, PLAYING, PAUSED, ERROR }

sealed interface TtsError {
    data class ModelLoadFailed(val reason: String) : TtsError
    data class InferenceFailed(val reason: String) : TtsError
    data class AudioError(val reason: String) : TtsError
    data class NotInitialized : TtsError
}