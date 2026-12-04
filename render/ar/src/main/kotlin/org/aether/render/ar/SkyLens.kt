package org.aether.render.ar

import android.content.Context
import android.hardware.Sensor
import android.hardware.SensorEvent
import android.hardware.SensorEventListener
import android.hardware.SensorManager
import android.location.GnssStatus
import android.location.Location
import android.location.LocationListener
import android.location.LocationManager
import android.opengl.Matrix
import android.os.Build
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleObserver
import androidx.lifecycle.OnLifecycleEvent
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import kotlinx.datetime.Instant
import kotlinx.serialization.Serializable
import org.aether.common.geo.H3Index
import org.aether.common.geo.Wgs84Point
import org.aether.model.Entity
import org.aether.model.EntityKind
import org.aether.model.EntityKey
import java.util.concurrent.ConcurrentHashMap

/**
 * Sky Lens AR per §3.3 SX-1, §23
 * - Sensor fusion: rotation vector + gyro + magnetic declination correction
 * - ARCore Geospatial for heading refinement (where available)
 * - ADS-B aircraft dead-reckoning (1-10s latency compensation)
 * - Satellite propagation via SGP4 (cached TLEs for offline)
 * - Uncertainty cone rendering when heading confidence low
 */

// ============================================================================
// Sensor Fusion for Device Pose
// ============================================================================

class PoseEstimator(
    private val context: Context,
    private val scope: CoroutineScope
) : SensorEventListener, LifecycleObserver, LocationListener {
    private val sensorManager = context.getSystemService(Context.SENSOR_SERVICE) as SensorManager
    private val locationManager = context.getSystemService(Context.LOCATION_SERVICE) as LocationManager
    
    // Sensor fusion state
    private var rotationVector: FloatArray? = null
    private var gyro: FloatArray? = null
    private var magneticField: FloatArray? = null
    private var accelerometer: FloatArray? = null
    private var lastGyroTimestamp: Long = 0
    
    // ARCore Geospatial pose (when available)
    private var geospatialPose: GeospatialPose? = null
    
    // Current best estimate
    private val _pose = MutableStateFlow<DevicePose>(DevicePose.IDENTITY)
    val pose: StateFlow<DevicePose> = _pose
    
    // Magnetic declination (updated from location)
    private var magneticDeclination: Double = 0.0
    private var lastLocation: Location? = null
    
    // Calibration
    private var isCalibrated = false
    private var calibrationSamples = 0
    private val calibrationTarget = 50

    @Serializable
    data class DevicePose(
        val timestamp: Long,
        val rotationMatrix: FloatArray,  // 16 elements (4x4)
        val heading: Double,             // Degrees, true north
        val pitch: Double,               // Degrees
        val roll: Double,                // Degrees
        val headingAccuracy: Double,     // Degrees (1-sigma)
        val pitchAccuracy: Double,
        val rollAccuracy: Double,
        val source: PoseSource,
        val location: Wgs84Point?
    ) {
        companion object {
            val IDENTITY = DevicePose(
                timestamp = 0,
                rotationMatrix = FloatArray(16).apply { this[0] = 1f; this[5] = 1f; this[10] = 1f; this[15] = 1f },
                heading = 0.0, pitch = 0.0, roll = 0.0,
                headingAccuracy = 180.0, pitchAccuracy = 180.0, rollAccuracy = 180.0,
                source = PoseSource.UNINITIALIZED,
                location = null
            )
        }
        
        fun getForwardVector(): FloatArray {
            // Extract forward from rotation matrix
            return floatArrayOf(
                -rotationMatrix[8],  // -Z in OpenGL
                -rotationMatrix[9],
                -rotationMatrix[10]
            )
        }
        
        fun getUpVector(): FloatArray {
            return floatArrayOf(
                rotationMatrix[4],   // Y in OpenGL
                rotationMatrix[5],
                rotationMatrix[6]
            )
        }
    }

    @Serializable
    enum class PoseSource {
        UNINITIALIZED,
        ROTATION_VECTOR,
        SENSOR_FUSION,
        ARCORE_GEOSPATIAL,
        COMPASS_FALLBACK
    }

    @Serializable
    data class GeospatialPose(
        val heading: Double,
        val headingAccuracy: Double,
        val horizontalAccuracy: Double,
        val verticalAccuracy: Double,
        val timestamp: Long
    )

    fun start() {
        // Rotation vector sensor (fused orientation)
        sensorManager.getDefaultSensor(Sensor.TYPE_ROTATION_VECTOR)?.let { sensor ->
            sensorManager.registerListener(this, sensor, SensorManager.SENSOR_DELAY_GAME)
        }
        
        // Gyroscope for high-rate updates
        sensorManager.getDefaultSensor(Sensor.TYPE_GYROSCOPE)?.let { sensor ->
            sensorManager.registerListener(this, sensor, SensorManager.SENSOR_DELAY_FASTEST)
        }
        
        // Magnetic field for calibration
        sensorManager.getDefaultSensor(Sensor.TYPE_MAGNETIC_FIELD)?.let { sensor ->
            sensorManager.registerListener(this, sensor, SensorManager.SENSOR_DELAY_UI)
        }
        
        // Accelerometer for gravity reference
        sensorManager.getDefaultSensor(Sensor.TYPE_ACCELEROMETER)?.let { sensor ->
            sensorManager.registerListener(this, sensor, SensorManager.SENSOR_DELAY_UI)
        }
        
        // Location for magnetic declination
        if (locationManager.isProviderEnabled(LocationManager.GPS_PROVIDER)) {
            locationManager.requestLocationUpdates(
                LocationManager.GPS_PROVIDER, 5000, 10f, this, scope.coroutineContext[android.os.Looper]!!
            )
        }
    }

    fun stop() {
        sensorManager.unregisterListener(this)
        locationManager.removeUpdates(this)
    }

    @OnLifecycleEvent(Lifecycle.Event.ON_RESUME)
    fun onResume() = start()

    @OnLifecycleEvent(Lifecycle.Event.ON_PAUSE)
    fun onPause() = stop()

    override fun onSensorChanged(event: SensorEvent) {
        when (event.sensor.type) {
            Sensor.TYPE_ROTATION_VECTOR -> {
                rotationVector = event.values.copyOf()
                updatePoseFromRotationVector()
            }
            Sensor.TYPE_GYROSCOPE -> {
                gyro = event.values.copyOf()
                integrateGyro(event.timestamp)
            }
            Sensor.TYPE_MAGNETIC_FIELD -> {
                magneticField = event.values.copyOf()
            }
            Sensor.TYPE_ACCELEROMETER -> {
                accelerometer = event.values.copyOf()
            }
        }
    }

    override fun onAccuracyChanged(sensor: Sensor, accuracy: Int) {
        // Handle sensor accuracy changes
    }

    override fun onLocationChanged(location: Location) {
        lastLocation = location
        updateMagneticDeclination(location)
        
        // Update pose location
        val currentPose = _pose.value
        _pose.value = currentPose.copy(
            location = Wgs84Point(
                location.latitude,
                location.longitude,
                location.altitude
            )
        )
    }

    private fun updateMagneticDeclination(location: Location) {
        // Use WMM model or NOAA API for declination
        // Simplified: approximate from location
        magneticDeclination = computeDeclination(location.latitude, location.longitude)
    }

    private fun computeDeclination(lat: Double, lon: Double): Double {
        // Simplified declination model (degrees)
        // In production, use WMM or NOAA Magnetic Calculator
        return 0.0
    }

    private fun updatePoseFromRotationVector() {
        rotationVector?.let { rv ->
            val rotationMatrix = FloatArray(16)
            SensorManager.getRotationMatrixFromVector(rotationMatrix, rv)
            
            val orientation = FloatArray(3)
            SensorManager.getOrientation(rotationMatrix, orientation)
            
            // orientation[0] = azimuth (radians, -PI to PI), orientation[1] = pitch, orientation[2] = roll
            var heading = Math.toDegrees(orientation[0].toDouble())
            heading = (heading + 360 + magneticDeclination) % 360 // True north
            
            val pitch = Math.toDegrees(orientation[1].toDouble())
            val roll = Math.toDegrees(orientation[2].toDouble())
            
            val accuracy = estimateAccuracyFromSensor()
            
            _pose.value = DevicePose(
                timestamp = System.currentTimeMillis(),
                rotationMatrix = rotationMatrix,
                heading = heading,
                pitch = pitch,
                roll = roll,
                headingAccuracy = accuracy,
                pitchAccuracy = accuracy,
                rollAccuracy = accuracy,
                source = if (isCalibrated) PoseSource.SENSOR_FUSION else PoseSource.ROTATION_VECTOR,
                location = lastLocation?.let { Wgs84Point(it.latitude, it.longitude, it.altitude) }
            )
        }
    }

    private fun integrateGyro(timestamp: Long) {
        if (lastGyroTimestamp > 0 && gyro != null) {
            val dt = (timestamp - lastGyroTimestamp) / 1e9 // nanoseconds to seconds
            // Gyro integration for high-rate pose updates between rotation vector updates
            // This would update the rotation matrix incrementally
        }
        lastGyroTimestamp = timestamp
    }

    private fun estimateAccuracyFromSensor(): Double {
        // Estimate heading accuracy from sensor fusion quality
        return if (isCalibrated) 5.0 else 20.0 // degrees
    }

    fun setARCoreGeospatialPose(pose: GeospatialPose) {
        geospatialPose = pose
        // Fuse with sensor pose
        fuseWithGeospatial()
    }

    private fun fuseWithGeospatial() {
        geospatialPose?.let { geo ->
            val current = _pose.value
            // Weighted fusion based on accuracy
            val sensorWeight = 1.0 / (current.headingAccuracy * current.headingAccuracy)
            val geoWeight = 1.0 / (geo.headingAccuracy * geo.headingAccuracy)
            val totalWeight = sensorWeight + geoWeight
            
            val fusedHeading = (current.heading * sensorWeight + geo.heading * geoWeight) / totalWeight
            val fusedAccuracy = 1.0 / kotlin.math.sqrt(totalWeight)
            
            _pose.value = current.copy(
                heading = fusedHeading,
                headingAccuracy = fusedAccuracy,
                source = PoseSource.ARCORE_GEOSPATIAL
            )
        }
    }
}

// ============================================================================
// ADS-B Aircraft Projection for Sky Lens
// ============================================================================

class AircraftProjector(
    private val scope: CoroutineScope
) {
    private val aircraftCache = ConcurrentHashMap<String, AircraftState>()
    private val MAX_AGE_MS = 10000 // 10 seconds

    @Serializable
    data class AircraftState(
        val icao24: String,
        val callsign: String?,
        val position: Wgs84Point,
        val velocity: Wgs84Point,      // degrees/sec, m/s
        val lastUpdate: Instant,
        val source: String,
        val uncertainty: Double        // meters
    )

    fun updateAircraft(entity: Entity) {
        entity.keys.icao24?.let { icao ->
            val state = entity.currentState?.let { state ->
                AircraftState(
                    icao24 = icao,
                    callsign = state.attributes["callsign"]?.getString(),
                    position = Wgs84Point(
                        state.position.latitude,
                        state.position.longitude,
                        state.position.height
                    ),
                    velocity = Wgs84Point(
                        state.velocity?.latitude ?: 0.0,
                        state.velocity?.longitude ?: 0.0,
                        state.velocity?.height ?: 0.0
                    ),
                    lastUpdate = Instant.now(),
                    source = entity.sourceIds.firstOrNull() ?: "unknown",
                    uncertainty = state.uncertainty?.toRadius() ?: 1000.0
                )
            }
            state?.let { aircraftCache[icao] = it }
        }
    }

    fun getProjectedAircraft(devicePose: PoseEstimator.DevicePose, timeOffsetMs: Long = 0): List<ProjectedAircraft> {
        val now = Instant.now()
        val result = mutableListOf<ProjectedAircraft>()
        
        aircraftCache.forEach { (icao, state) ->
            val age = now.epochMilliseconds - state.lastUpdate.epochMilliseconds
            if (age > MAX_AGE_MS) {
                aircraftCache.remove(icao)
                return@forEach
            }
            
            // Dead-reckon position
            val projectedPos = deadReckon(state, timeOffsetMs)
            
            // Compute screen position
            val screenPos = projectToScreen(projectedPos, devicePose)
            screenPos?.let { result.add(it) }
        }
        
        return result
    }

    private fun deadReckon(state: AircraftState, timeOffsetMs: Long): Wgs84Point {
        val dt = (timeOffsetMs / 1000.0) // seconds
        // Simple linear propagation
        val lat = state.position.latitude + state.velocity.latitude * dt / 111000.0 // deg per m
        val lon = state.position.longitude + state.velocity.longitude * dt / (111000.0 * kotlin.math.cos(Math.toRadians(state.position.latitude)))
        val alt = state.position.height + state.velocity.height * dt
        
        // Increase uncertainty with time
        val uncertaintyGrowth = state.uncertainty + (state.velocity.latitude.absoluteValue + state.velocity.longitude.absoluteValue) * dt * 0.5
        
        return Wgs84Point(lat, lon, alt)
    }

    private fun projectToScreen(aircraftPos: Wgs84Point, devicePose: PoseEstimator.DevicePose): ProjectedAircraft? {
        val devicePos = devicePose.location ?: return null
        
        // Compute relative position
        val dLat = aircraftPos.latitude - devicePos.latitude
        val dLon = aircraftPos.longitude - devicePos.longitude
        val dAlt = aircraftPos.height - devicePos.height
        
        // Convert to local tangent plane (ENU)
        val east = dLon * 111000.0 * kotlin.math.cos(Math.toRadians(devicePos.latitude))
        val north = dLat * 111000.0
        val up = dAlt
        
        // Rotate to device frame
        val headingRad = Math.toRadians(devicePose.heading)
        val pitchRad = Math.toRadians(devicePose.pitch)
        val rollRad = Math.toRadians(devicePose.roll)
        
        // Rotation matrix from ENU to device
        val cosH = kotlin.math.cos(headingRad)
        val sinH = kotlin.math.sin(headingRad)
        val cosP = kotlin.math.cos(pitchRad)
        val sinP = kotlin.math.sin(pitchRad)
        val cosR = kotlin.math.cos(rollRad)
        val sinR = kotlin.math.sin(rollRad)
        
        // Device forward vector
        val forwardX = -sinH * cosP
        val forwardY = cosH * cosP
        val forwardZ = sinP
        
        // Device right vector
        val rightX = cosH * cosR + sinH * sinP * sinR
        val rightY = sinH * cosR - cosH * sinP * sinR
        val rightZ = -cosP * sinR
        
        // Device up vector
        val upX = -cosH * sinR + sinH * sinP * cosR
        val upY = -sinH * sinR - cosH * sinP * cosR
        val upZ = cosP * cosR
        
        // Project relative position to device frame
        val x = east * rightX + north * forwardX + up * upX
        val y = east * rightY + north * forwardY + up * upY
        val z = east * rightZ + north * forwardZ + up * upZ
        
        // Check if in front of camera (z < 0 in OpenGL)
        if (z >= 0) return null
        
        // Perspective projection
        val fov = Math.toRadians(60.0) // 60 degree FOV
        val aspect = 1.0 // Will be adjusted by renderer
        val screenX = (x / -z) * kotlin.math.tan(fov / 2) * aspect
        val screenY = (y / -z) * kotlin.math.tan(fov / 2)
        
        // Convert to normalized device coordinates (-1 to 1)
        val ndcX = screenX
        val ndcY = -screenY // Flip Y for screen coordinates
        
        // Check if in view
        if (ndcX.absoluteValue > 1.0 || ndcY.absoluteValue > 1.0) return null
        
        // Compute angular size for label scaling
        val distance = kotlin.math.sqrt(x * x + y * y + z * z)
        val angularSize = 2.0 * kotlin.math.atan(50.0 / distance) // 50m typical aircraft size
        
        return ProjectedAircraft(
            icao24 = icao24,
            callsign = callsign,
            ndcX = ndcX.toFloat(),
            ndcY = ndcY.toFloat(),
            distance = distance,
            heading = aircraftPos.heading,
            altitude = aircraftPos.height,
            angularSize = angularSize,
            uncertainty = state.uncertainty + (System.currentTimeMillis() - state.lastUpdate.epochMilliseconds) / 1000.0 * 100.0
        )
    }

    @Serializable
    data class ProjectedAircraft(
        val icao24: String,
        val callsign: String?,
        val ndcX: Float,
        val ndcY: Float,
        val distance: Double,
        val heading: Double,
        val altitude: Double,
        val angularSize: Double,
        val uncertainty: Double
    ) {
        fun getScreenPosition(screenWidth: Int, screenHeight: Int): android.graphics.Point {
            return android.graphics.Point(
                ((ndcX + 1) * screenWidth / 2).toInt(),
                ((1 - ndcY) * screenHeight / 2).toInt()
            )
        }
        
        fun getUncertaintyCone(devicePose: PoseEstimator.DevicePose): UncertaintyCone {
            val headingError = devicePose.headingAccuracy
            val angularRadius = kotlin.math.atan(uncertainty / distance)
            return UncertaintyCone(
                centerX = ndcX,
                centerY = ndcY,
                angularRadius = angularRadius,
                headingError = headingError
            )
        }
    }

    @Serializable
    data class UncertaintyCone(
        val centerX: Float,
        val centerY: Float,
        val angularRadius: Double,
        val headingError: Double
    )
}

// ============================================================================
// Satellite Propagation (SGP4) for Offline Sky Lens
// ============================================================================

class SatellitePropagator(
    private val scope: CoroutineScope
) {
    private val tleCache = ConcurrentHashMap<Int, TleData>()
    private val positionCache = ConcurrentHashMap<String, SatellitePosition>()

    @Serializable
    data class TleData(
        val noradId: Int,
        val name: String,
        val line1: String,
        val line2: String,
        val epoch: Instant
    )

    @Serializable
    data class SatellitePosition(
        val noradId: Int,
        val position: Wgs84Point,
        val velocity: Wgs84Point,
        val timestamp: Instant,
        val isEclipsed: Boolean,
        val magnitude: Double?
    )

    fun loadTles(tles: List<TleData>) {
        tles.forEach { tleCache[it.noradId] = it }
    }

    fun getVisibleSatellites(
        observerPos: Wgs84Point,
        timestamp: Instant,
        minElevation: Double = 10.0
    ): List<SatellitePosition> {
        val results = mutableListOf<SatellitePosition>()
        
        tleCache.forEach { (noradId, tle) ->
            val cacheKey = "$noradId-${timestamp.epochMilliseconds / 1000}"
            val cached = positionCache[cacheKey]
            
            if (cached != null && cached.timestamp == timestamp) {
                if (cached.position.height > 0 && elevation(observerPos, cached.position) >= minElevation) {
                    results.add(cached)
                }
            } else {
                // Propagate using SGP4 (would call native SGP4 implementation)
                val position = propagateSGP4(tle, timestamp)
                if (position != null && elevation(observerPos, position) >= minElevation) {
                    results.add(position)
                    positionCache[cacheKey] = position
                }
            }
        }
        
        // Clean old cache entries
        val cutoff = timestamp.minus(300) // 5 minutes
        positionCache.entries.removeIf { it.value.timestamp < cutoff }
        
        return results
    }

    private fun propagateSGP4(tle: TleData, timestamp: Instant): SatellitePosition? {
        // In production, call SGP4 implementation (e.g., Orekit or native port)
        // This is a placeholder showing the interface
        return null
    }

    private fun elevation(observer: Wgs84Point, satellite: Wgs84Point): Double {
        // Compute elevation angle
        val dLat = satellite.latitude - observer.latitude
        val dLon = satellite.longitude - observer.longitude
        val dAlt = satellite.height - observer.height
        
        val horizontalDist = kotlin.math.sqrt(
            (dLat * 111000.0).pow(2) + (dLon * 111000.0 * kotlin.math.cos(Math.toRadians(observer.latitude))).pow(2)
        )
        
        return Math.toDegrees(kotlin.math.atan2(dAlt, horizontalDist))
    }
}

// ============================================================================
// Sky Lens AR Overlay Composable
// ============================================================================

@Composable
fun SkyLensOverlay(
    devicePose: PoseEstimator.DevicePose,
    aircraftProjector: AircraftProjector,
    satellitePropagator: SatellitePropagator,
    onEntityClick: (String, EntityKind) -> Unit,
    modifier: Modifier = Modifier
) {
    val projectedAircraft = remember { mutableStateListOf<AircraftProjector.ProjectedAircraft>() }
    val visibleSatellites = remember { mutableStateListOf<SatellitePropagator.SatellitePosition>() }
    
    LaunchedEffect(devicePose) {
        // Update projections
        projectedAircraft.clear()
        projectedAircraft.addAll(aircraftProjector.getProjectedAircraft(devicePose))
        
        devicePose.location?.let { loc ->
            visibleSatellites.clear()
            visibleSatellites.addAll(satellitePropagator.getVisibleSatellites(loc, Instant.now()))
        }
    }
    
    Box(modifier.fillMaxSize()) {
        // Aircraft labels
        projectedAircraft.forEach { aircraft ->
            val screenPos = aircraft.getScreenPosition(
                LocalConfiguration.current.screenWidthDp.dp.toPx(),
                LocalConfiguration.current.screenHeightDp.dp.toPx()
            )
            
            SkyLensLabel(
                position = screenPos,
                primaryText = aircraft.callsign ?: aircraft.icao24,
                secondaryText = "FL${(aircraft.altitude / 30.48).toInt()} • ${(aircraft.distance / 1000).toInt()}km",
                uncertaintyCone = aircraft.getUncertaintyCone(devicePose),
                onClick = { onEntityClick(aircraft.icao24, EntityKind.AIRCRAFT) }
            )
        }
        
        // Satellite labels
        visibleSatellites.forEach { sat ->
            // Project satellite to screen (similar to aircraft)
            // ...
        }
        
        // Heading indicator
        HeadingIndicator(heading = devicePose.heading, accuracy = devicePose.headingAccuracy)
        
        // Calibration prompt
        if (devicePose.source == PoseEstimator.PoseSource.UNINITIALIZED || 
            devicePose.source == PoseEstimator.PoseSource.ROTATION_VECTOR) {
            CalibrationPrompt()
        }
    }
}

@Composable
fun SkyLensLabel(
    position: android.graphics.Point,
    primaryText: String,
    secondaryText: String,
    uncertaintyCone: AircraftProjector.UncertaintyCone?,
    onClick: () -> Unit,
    modifier: Modifier = Modifier
) {
    Box(
        modifier = modifier
            .offset(x = (position.x - 100).dp, y = (position.y - 50).dp)
            .size(200.dp, 100.dp)
            .fillMaxSize()
            .clip(RoundedCornerShape(8.dp))
            .background(Color.White.copy(alpha = 0.9f))
            .padding(8.dp)
            .pointerInput(Unit) {
                detectTapGestures(onTap = onClick)
            }
    ) {
        Column {
            Text(primaryText, fontWeight = FontWeight.Bold, fontSize = 14.sp)
            Text(secondaryText, fontSize = 12.sp, color = Color.Gray)
            
            uncertaintyCone?.let { cone ->
                if (cone.headingError > 10.0) {
                    Text("⚠ Heading uncertain ±${cone.headingError.toInt()}°", 
                        fontSize = 10.sp, color = Color.Orange)
                }
            }
        }
    }
}

@Composable
fun HeadingIndicator(heading: Double, accuracy: Double) {
    // Compass rose at top of screen
}

@Composable
fun CalibrationPrompt() {
    // "Move device in figure-8 pattern to calibrate compass"
}