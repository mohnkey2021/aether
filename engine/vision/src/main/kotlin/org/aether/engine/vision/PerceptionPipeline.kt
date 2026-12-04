package org.aether.engine.vision

import android.graphics.Rect
import android.media.Image
import androidx.camera.core.ImageAnalysis
import androidx.camera.core.ImageProxy
import androidx.lifecycle.LifecycleOwner
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import org.aether.common.geo.Wgs84Point
import org.aether.common.result.Result
import org.aether.model.Observation
import org.aether.model.PrivacyClass
import java.util.concurrent.Executors

/**
 * Perception Pipeline per §8.1:
 * source → HW decode → motion gate → detector → tracker → attribute classifiers → event builder → Priority Engine
 */

// ============================================================================
// Pipeline Stages
// ============================================================================

/**
 * Motion Gate - Low-res frame differencing [Frigate pattern ✓]
 * Runs at 1-2 fps, only triggers detector when motion detected in zones
 */
class MotionGate(
    private val config: MotionGateConfig,
    private val scope: CoroutineScope
) {
    private var previousFrame: ImageProxy? = null
    private val motionChannel = Channel<MotionEvent>(config.bufferSize)

    data class MotionEvent(
        val timestamp: Long,
        val regions: List<Rect>,  // Regions with motion
        val magnitude: Float      // Overall motion magnitude
    )

    data class MotionGateConfig(
        val analysisRateFps: Float = 2.0f,
        val motionThreshold: Float = 0.05f,
        val minMotionArea: Int = 100,
        val bufferSize: Int = 10,
        val zones: List<Rect> = emptyList()  // Watch zones in pixel coordinates
    )

    fun processFrame(frame: ImageProxy): Boolean {
        // Convert to grayscale low-res (e.g., 320x240)
        val currentGray = convertToGrayscale(frame, config.analysisRateFps)
        
        if (previousFrame != null) {
            val motion = computeFrameDifference(previousFrame!!, currentGray)
            if (motion.magnitude > config.motionThreshold) {
                val filteredRegions = filterByZones(motion.regions)
                if (filteredRegions.isNotEmpty()) {
                    scope.launch {
                        motionChannel.send(MotionEvent(frame.timestamp, filteredRegions, motion.magnitude))
                    }
                    previousFrame = frame // Keep for next comparison
                    return true // Motion detected
                }
            }
        }
        
        previousFrame = frame
        return false // No significant motion
    }

    fun getMotionChannel() = motionChannel.receiveAsFlow()

    private fun convertToGrayscale(frame: ImageProxy, targetFps: Float): ByteArray {
        // Implementation: downsample Y plane from YUV_420_888
        return ByteArray(0)
    }

    private fun computeFrameDifference(prev: ByteArray, curr: ByteArray): MotionEvent {
        // Implementation: absolute difference + thresholding + connected components
        return MotionEvent(System.currentTimeMillis(), emptyList(), 0f)
    }

    private fun filterByZones(regions: List<Rect>): List<Rect> {
        if (config.zones.isEmpty()) return regions
        return regions.filter { region ->
            config.zones.any { zone -> Rect.intersects(region, zone) }
        }
    }
}

/**
 * Detector - RF-DETR class, LiteRT GPU/NPU per §8.1, §4.2
 */
interface Detector {
    suspend fun detect(frame: ImageProxy, regions: List<Rect>): Result<List<Detection>>
    
    data class Detection(
        val classId: Int,
        val className: String,
        val confidence: Float,
        val boundingBox: Rect,
        val trackingId: Long? = null
    )
}

/**
 * RF-DETR LiteRT implementation
 */
class RfDetrDetector(
    private val modelPath: String,
    private val config: DetectorConfig
) : Detector {
    private var interpreter: Any? = null // LiteRT interpreter
    private val labels = listOf("person", "vehicle", "package", "animal", "bicycle", "motorcycle")

    data class DetectorConfig(
        val inputSize: Int = 640,
        val confidenceThreshold: Float = 0.5f,
        val iouThreshold: Float = 0.45f,
        val maxDetections: Int = 100,
        val useNpu: Boolean = true,
        val numThreads: Int = 4
    )

    init {
        // Initialize LiteRT interpreter with GPU/NPU delegate
    }

    override suspend fun detect(frame: ImageProxy, regions: List<Rect>): Result<List<Detection>> {
        // Preprocess regions -> tensor
        // Run inference
        // Postprocess: NMS, confidence filtering
        // Return detections
        return Result.success(emptyList())
    }
}

/**
 * Tracker - ByteTrack / BoT-SORT with camera-motion compensation
 */
interface Tracker {
    suspend fun update(detections: List<Detector.Detection>, frameTimestamp: Long): List<Track>
    
    data class Track(
        val trackId: Long,
        val classId: Int,
        val className: String,
        val confidence: Float,
        val boundingBox: Rect,
        val velocity: Velocity?,
        val age: Int,
        val hits: Int
    )
    
    data class Velocity(val x: Float, val y: Float)
}

/**
 * ByteTrack implementation (reimplemented from MIT original per ADR-008)
 */
class ByteTrackTracker(
    private val config: TrackerConfig
) : Tracker {
    private val tracks = mutableMapOf<Long, TrackState>()
    private var nextTrackId = 1L
    private var frameCount = 0

    data class TrackerConfig(
        val trackThresh: Float = 0.5f,
        val trackBuffer: Int = 30,
        val matchThresh: Float = 0.8f,
        val minBoxArea: Float = 100f,
        val mot20: Boolean = false
    )

    data class TrackState(
        val track: Track,
        val state: TrackStateEnum,
        val frameId: Int,
        val startFrame: Int
    )

    enum class TrackStateEnum { NEW, TRACKED, LOST, REMOVED }

    override suspend fun update(detections: List<Detector.Detection>, frameTimestamp: Long): List<Track> {
        frameCount++
        // Implementation: Kalman filter prediction -> Hungarian matching -> state update
        return emptyList()
    }
}

/**
 * Camera-motion compensated BoT-SORT for handheld phones
 */
class BotSortTracker(
    private val config: BotSortConfig
) : Tracker {
    data class BotSortConfig(
        val trackThresh: Float = 0.5f,
        val trackBuffer: Int = 30,
        val matchThresh: Float = 0.8f,
        val cmcMethod: String = "orb",  // Camera motion compensation
        val withReid: Boolean = false
    )

    override suspend fun update(detections: List<Detector.Detection>, frameTimestamp: Long): List<Track> {
        // Implementation: CMC + Kalman + ReID embedding matching
        return emptyList()
    }
}

/**
 * Event Builder - Zones, line-crossing, dwell, abandoned object
 */
class EventBuilder(
    private val config: EventBuilderConfig
) {
    data class EventBuilderConfig(
        val zones: Map<String, ZoneConfig> = emptyMap(),
        val lines: Map<String, LineConfig> = emptyMap(),
        val dwellThresholdSeconds: Int = 30,
        val abandonedObjectThresholdSeconds: Int = 300
    )

    data class ZoneConfig(
        val polygon: List<Wgs84Point>,
        val pixelPolygon: List<android.graphics.Point>,
        val eventTypes: Set<String> = setOf("enter", "exit", "loiter")
    )

    data class LineConfig(
        val start: android.graphics.Point,
        val end: android.graphics.Point,
        val direction: LineDirection = LineDirection.BOTH
    )

    enum class LineDirection { A_TO_B, B_TO_A, BOTH }

    data class CameraEvent(
        val eventId: String,
        val eventType: String,  // "zone_enter", "zone_exit", "line_cross", "dwell", "abandoned"
        val trackId: Long,
        val className: String,
        val confidence: Float,
        val timestamp: Long,
        val zoneId: String?,
        val lineId: String?,
        val metadata: Map<String, Any>
    )

    private val trackStates = mutableMapOf<Long, TrackState>()

    data class TrackState(
        val zoneEntries: MutableMap<String, Long> = mutableMapOf(),  // zoneId -> entryTime
        val lineCrossings: MutableList<LineCrossing> = mutableListOf(),
        val lastPosition: android.graphics.Point? = null,
        val stationarySince: Long? = null
    )

    data class LineCrossing(val lineId: String, val direction: LineDirection, val timestamp: Long)

    fun processTracks(tracks: List<Tracker.Track), cameraPose: CameraPose?): List<CameraEvent> {
        val events = mutableListOf<CameraEvent>()
        val currentTime = System.currentTimeMillis()
        
        tracks.forEach { track ->
            val state = trackStates.getOrPut(track.trackId) { TrackState() }
            
            // Zone events
            config.zones.forEach { (zoneId, zoneConfig) ->
                val inZone = isPointInPolygon(track.boundingBox.centerPoint(), zoneConfig.pixelPolygon)
                val wasInZone = state.zoneEntries.containsKey(zoneId)
                
                if (inZone && !wasInZone) {
                    state.zoneEntries[zoneId] = currentTime
                    events.add(CameraEvent(
                        eventId = java.util.UUID.randomUUID().toString(),
                        eventType = "zone_enter",
                        trackId = track.trackId,
                        className = track.className,
                        confidence = track.confidence,
                        timestamp = currentTime,
                        zoneId = zoneId,
                        lineId = null,
                        metadata = mapOf("zone" to zoneId)
                    ))
                } else if (!inZone && wasInZone) {
                    val entryTime = state.zoneEntries.remove(zoneId)!!
                    val dwellTime = (currentTime - entryTime) / 1000
                    events.add(CameraEvent(
                        eventId = java.util.UUID.randomUUID().toString(),
                        eventType = "zone_exit",
                        trackId = track.trackId,
                        className = track.className,
                        confidence = track.confidence,
                        timestamp = currentTime,
                        zoneId = zoneId,
                        lineId = null,
                        metadata = mapOf("zone" to zoneId, "dwell_seconds" to dwellTime)
                    ))
                    
                    if (dwellTime >= config.dwellThresholdSeconds) {
                        events.add(CameraEvent(
                            eventId = java.util.UUID.randomUUID().toString(),
                            eventType = "dwell",
                            trackId = track.trackId,
                            className = track.className,
                            confidence = track.confidence,
                            timestamp = currentTime,
                            zoneId = zoneId,
                            lineId = null,
                            metadata = mapOf("zone" to zoneId, "dwell_seconds" to dwellTime)
                        ))
                    }
                }
            }
            
            // Line crossing
            config.lines.forEach { (lineId, lineConfig) ->
                val crossed = checkLineCrossing(
                    state.lastPosition, 
                    track.boundingBox.centerPoint(), 
                    lineConfig
                )
                if (crossed != null) {
                    events.add(CameraEvent(
                        eventId = java.util.UUID.randomUUID().toString(),
                        eventType = "line_cross",
                        trackId = track.trackId,
                        className = track.className,
                        confidence = track.confidence,
                        timestamp = currentTime,
                        zoneId = null,
                        lineId = lineId,
                        metadata = mapOf("line" to lineId, "direction" to crossed.name)
                    ))
                }
            }
            
            // Abandoned object detection
            if (track.className in setOf("package", "bag")) {
                val position = track.boundingBox.centerPoint()
                if (state.lastPosition != null && distance(position, state.lastPosition!!) < 10) {
                    if (state.stationarySince == null) {
                        state.stationarySince = currentTime
                    } else if (currentTime - state.stationarySince!! >= config.abandonedObjectThresholdSeconds * 1000) {
                        events.add(CameraEvent(
                            eventId = java.util.UUID.randomUUID().toString(),
                            eventType = "abandoned_object",
                            trackId = track.trackId,
                            className = track.className,
                            confidence = track.confidence,
                            timestamp = currentTime,
                            zoneId = null,
                            lineId = null,
                            metadata = mapOf("stationary_seconds" to (currentTime - state.stationarySince!!) / 1000)
                        ))
                    }
                } else {
                    state.stationarySince = null
                }
            }
            
            state.lastPosition = track.boundingBox.centerPoint()
        }
        
        return events
    }

    private fun isPointInPolygon(point: android.graphics.Point, polygon: List<android.graphics.Point>): Boolean {
        // Ray casting
        var inside = false
        var j = polygon.size - 1
        for (i in polygon.indices) {
            val pi = polygon[i]
            val pj = polygon[j]
            if ((pi.y > point.y) != (pj.y > point.y) &&
                point.x < (pj.x - pi.x) * (point.y - pi.y) / (pj.y - pi.y) + pi.x) {
                inside = !inside
            }
            j = i
        }
        return inside
    }

    private fun checkLineCrossing(prev: android.graphics.Point?, curr: android.graphics.Point, line: LineConfig): LineDirection? {
        prev?.let { p ->
            val cross1 = crossProduct(line.start, line.end, p)
            val cross2 = crossProduct(line.start, line.end, curr)
            if (cross1 * cross2 < 0) {
                val dir = crossProduct(p, curr, line.start) * crossProduct(p, curr, line.end)
                return when {
                    dir < 0 && line.direction in setOf(LineDirection.A_TO_B, LineDirection.BOTH) -> LineDirection.A_TO_B
                    dir > 0 && line.direction in setOf(LineDirection.B_TO_A, LineDirection.BOTH) -> LineDirection.B_TO_A
                    else -> null
                }
            }
        }
        return null
    }

    private fun crossProduct(a: android.graphics.Point, b: android.graphics.Point, p: android.graphics.Point): Float {
        return (b.x - a.x) * (p.y - a.y) - (b.y - a.y) * (p.x - a.x)
    }

    private fun distance(a: android.graphics.Point, b: android.graphics.Point): Float {
        val dx = a.x - b.x
        val dy = a.y - b.y
        return kotlin.math.sqrt(dx * dx + dy * dy).toFloat()
    }
}

/**
 * Camera pose for geo-registration
 */
data class CameraPose(
    val position: Wgs84Point,
    val orientation: Orientation,
    val fov: Double,  // Horizontal field of view degrees
    val imageWidth: Int,
    val imageHeight: Int
)

data class Orientation(
    val yaw: Double,   // Degrees, 0 = North
    val pitch: Double, // Degrees
    val roll: Double   // Degrees
)

/**
 * Sampling and Thermal Governor per §8.2
 */
class SamplingGovernor(
    private val config: GovernorConfig
) {
    enum class State { IDLE, ACTIVE, BURST, THROTTLED }

    data class GovernorConfig(
        val idleFps: Float = 1.5f,
        val activeFps: Float = 10.0f,
        val burstFps: Float = 30.0f,
        val burstDurationMs: Long = 10000,
        val thermalThrottleThreshold: Int = 2,  // Android thermal status MODERATE
        val batteryThreshold: Int = 15  // Percent
    )

    private var currentState = State.IDLE
    private var burstStartTime: Long = 0

    fun updateState(
        hasMotion: Boolean,
        hasElevatedEvent: Boolean,
        thermalStatus: Int,
        batteryLevel: Int
    ): State {
        val previousState = currentState
        
        when {
            thermalStatus >= config.thermalThrottleThreshold || batteryLevel <= config.batteryThreshold -> {
                currentState = State.THROTTLED
            }
            hasElevatedEvent -> {
                if (currentState != State.BURST) {
                    burstStartTime = System.currentTimeMillis()
                }
                currentState = State.BURST
            }
            hasMotion -> {
                currentState = State.ACTIVE
            }
            else -> {
                currentState = State.IDLE
            }
        }

        // Check burst timeout
        if (currentState == State.BURST && 
            System.currentTimeMillis() - burstStartTime > config.burstDurationMs) {
            currentState = if (hasMotion) State.ACTIVE else State.IDLE
        }

        return currentState
    }

    fun getTargetFps(state: State): Float = when (state) {
        State.IDLE -> config.idleFps
        State.ACTIVE -> config.activeFps
        State.BURST -> config.burstFps
        State.THROTTLED -> config.idleFps
    }

    fun getCurrentState() = currentState
}

/**
 * Main Perception Pipeline orchestrating all stages
 */
class PerceptionPipeline(
    private val motionGate: MotionGate,
    private val detector: Detector,
    private val tracker: Tracker,
    private val eventBuilder: EventBuilder,
    private val governor: SamplingGovernor,
    private val scope: CoroutineScope
) {
    private val analysisExecutor = Executors.newSingleThreadExecutor()
    private val outputChannel = Channel<PerceptionOutput>(100)

    data class PerceptionOutput(
        val timestamp: Long,
        val events: List<EventBuilder.CameraEvent>,
        val tracks: List<Tracker.Track>,
        val governorState: SamplingGovernor.State,
        val frameMetadata: FrameMetadata
    )

    data class FrameMetadata(
        val frameId: Long,
        val processingTimeMs: Long,
        val detectorTimeMs: Long,
        val trackerTimeMs: Long
    )

    fun processFrame(frame: ImageProxy, cameraPose: CameraPose?, thermalStatus: Int, batteryLevel: Int) {
        scope.launch(Dispatchers.IO) {
            val startTime = System.currentTimeMillis()
            
            // Motion gate
            val hasMotion = motionGate.processFrame(frame)
            
            // Governor
            val hasElevatedEvent = false // Would come from Priority Engine
            val governorState = governor.updateState(hasMotion, hasElevatedEvent, thermalStatus, batteryLevel)
            val targetFps = governor.getTargetFps(governorState)
            
            var events = emptyList<EventBuilder.CameraEvent>()
            var tracks = emptyList<Tracker.Track>()
            var detectorTime = 0L
            var trackerTime = 0L
            
            if (hasMotion || governorState == SamplingGovernor.State.BURST) {
                // Detector
                val detectorStart = System.currentTimeMillis()
                val detectionResult = detector.detect(frame, emptyList()) // Regions from motion gate
                detectorTime = System.currentTimeMillis() - detectorStart
                
                detectionResult.onSuccess { detections ->
                    // Tracker
                    val trackerStart = System.currentTimeMillis()
                    tracks = tracker.update(detections, frame.timestamp)
                    trackerTime = System.currentTimeMillis() - trackerStart
                    
                    // Event builder
                    events = eventBuilder.processTracks(tracks, cameraPose)
                }
            }
            
            val output = PerceptionOutput(
                timestamp = frame.timestamp,
                events = events,
                tracks = tracks,
                governorState = governorState,
                frameMetadata = FrameMetadata(
                    frameId = frame.timestamp,
                    processingTimeMs = System.currentTimeMillis() - startTime,
                    detectorTimeMs = detectorTime,
                    trackerTimeMs = trackerTime
                )
            )
            
            scope.launch { outputChannel.send(output) }
        }
    }

    fun getOutputFlow() = outputChannel.receiveAsFlow()
}