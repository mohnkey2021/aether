package org.aether.render.globe

import android.content.Context
import android.util.Log
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import java.io.File

/**
 * Kotlin wrapper for Cesium Native globe renderer
 * Per §4.2, §10.1: Cesium Native via JNI, Vulkan with GLES fallback
 */
class CesiumGlobeRenderer private constructor(
    private val nativeHandle: Long,
    private val context: Context
) {
    companion object {
        private const val TAG = "CesiumGlobeRenderer"
        private var instance: CesiumGlobeRenderer? = null

        fun initialize(
            context: Context,
            assetAccessor: AssetAccessor,
            initialCamera: DoubleArray
        ): CesiumGlobeRenderer {
            synchronized(this) {
                if (instance != null) return instance!!
                
                val cacheDir = File(context.cacheDir, "cesium").apply { mkdirs() }
                val handle = nativeInit(assetAccessor, cacheDir.absolutePath, initialCamera)
                instance = CesiumGlobeRenderer(handle, context)
                return instance!!
            }
        }

        fun getInstance(): CesiumGlobeRenderer? = instance

        fun shutdown() {
            synchronized(this) {
                instance?.nativeDestroy()
                instance = null
            }
        }
    }

    // Camera: [longitude, latitude, height, heading, pitch, roll]
    fun updateCamera(camera: DoubleArray) {
        require(camera.size >= 6) { "Camera array must have at least 6 elements" }
        nativeUpdateCamera(nativeHandle, camera)
    }

    fun renderFrame() {
        nativeRenderFrame(nativeHandle)
    }

    // Layer management
    fun addLayer(type: LayerType, url: String, options: String = "{}"): Long {
        return nativeAddLayer(nativeHandle, type.name, url, options)
    }

    fun removeLayer(layerHandle: Long) {
        nativeRemoveLayer(nativeHandle, layerHandle)
    }

    fun setLayerVisible(layerHandle: Long, visible: Boolean) {
        nativeSetLayerVisible(nativeHandle, layerHandle, visible)
    }

    // Entity management
    fun addEntity(
        entityId: String,
        longitude: Double,
        latitude: Double,
        height: Double,
        modelUrl: String,
        orientation: DoubleArray = doubleArrayOf(0.0, 0.0, 0.0)
    ): Long {
        return nativeAddEntity(nativeHandle, entityId, longitude, latitude, height, modelUrl, orientation)
    }

    fun updateEntity(
        entityHandle: Long,
        longitude: Double,
        latitude: Double,
        height: Double,
        orientation: DoubleArray = doubleArrayOf(0.0, 0.0, 0.0)
    ) {
        nativeUpdateEntity(nativeHandle, entityHandle, longitude, latitude, height, orientation)
    }

    fun removeEntity(entityHandle: Long) {
        nativeRemoveEntity(nativeHandle, entityHandle)
    }

    // Picking
    fun pickEntity(x: Int, y: Int): String? {
        val result = nativePickEntity(nativeHandle, x, y)
        return if (result.isNotBlank()) result else null
    }

    // Metrics
    data class Metrics(
        val frameTimeMs: Double,
        val gpuTimeMs: Double,
        val cpuTimeMs: Double,
        val drawCalls: Int,
        val triangles: Long,
        val textureMemoryMb: Double,
        val geometryMemoryMb: Double
    )

    fun getMetrics(): Metrics {
        val array = nativeGetMetrics(nativeHandle)
        return Metrics(
            frameTimeMs = array.getOrNull(0) ?: 0.0,
            gpuTimeMs = array.getOrNull(1) ?: 0.0,
            cpuTimeMs = array.getOrNull(2) ?: 0.0,
            drawCalls = array.getOrNull(3)?.toInt() ?: 0,
            triangles = array.getOrNull(4)?.toLong() ?: 0,
            textureMemoryMb = array.getOrNull(5) ?: 0.0,
            geometryMemoryMb = array.getOrNull(6) ?: 0.0
        )
    }

    // Native methods
    private external fun nativeInit(
        assetAccessor: AssetAccessor,
        cacheDirectory: String,
        initialCamera: DoubleArray
    ): Long

    private external fun nativeDestroy()

    private external fun nativeUpdateCamera(handle: Long, camera: DoubleArray)

    private external fun nativeRenderFrame(handle: Long)

    private external fun nativeAddLayer(handle: Long, layerType: String, layerUrl: String, layerOptions: String): Long

    private external fun nativeRemoveLayer(handle: Long, layerHandle: Long)

    private external fun nativeSetLayerVisible(handle: Long, layerHandle: Long, visible: Boolean)

    private external fun nativeAddEntity(
        handle: Long,
        entityId: String,
        longitude: Double,
        latitude: Double,
        height: Double,
        modelUrl: String,
        orientation: DoubleArray
    ): Long

    private external fun nativeUpdateEntity(
        handle: Long,
        entityHandle: Long,
        longitude: Double,
        latitude: Double,
        height: Double,
        orientation: DoubleArray
    )

    private external fun nativeRemoveEntity(handle: Long, entityHandle: Long)

    private external fun nativePickEntity(handle: Long, x: Int, y: Int): String

    private external fun nativeGetMetrics(handle: Long): DoubleArray

    init {
        System.loadLibrary("cesium_bridge")
        System.loadLibrary("cesium_native")
    }
}

enum class LayerType {
    TERRAIN,
    IMAGERY,
    BUILDINGS,
    VECTOR_OVERLAY,
    ENTITY_LAYER,
    TRAILS,
    H3_HEATMAP,
    HUD
}

/**
 * Asset accessor interface for Cesium Native
 */
interface AssetAccessor {
    fun get(url: String): AssetRequest
}

interface AssetRequest {
    fun start(callback: (AssetResponse) -> Unit)
    fun cancel()
}

data class AssetResponse(
    val url: String,
    val statusCode: Int,
    val headers: Map<String, String>,
    val data: ByteArray?,
    val error: String?
)

/**
 * Globe view state for Compose integration
 */
data class GlobeViewState(
    val camera: DoubleArray,  // [lon, lat, height, heading, pitch, roll]
    val layers: Map<Long, LayerState>,
    val entities: Map<Long, EntityState>,
    val metrics: CesiumGlobeRenderer.Metrics?
)

data class LayerState(
    val handle: Long,
    val type: LayerType,
    val url: String,
    val visible: Boolean,
    val opacity: Float = 1.0f
)

data class EntityState(
    val handle: Long,
    val entityId: String,
    val longitude: Double,
    val latitude: Double,
    val height: Double,
    val modelUrl: String,
    val orientation: DoubleArray
)

/**
 * CoroutineScope for render thread
 */
class RenderScope(private val renderer: CesiumGlobeRenderer) : CoroutineScope by CoroutineScope(Dispatchers.Default) {
    fun startRenderLoop(onFrame: (CesiumGlobeRenderer.Metrics) -> Unit) {
        launch {
            while (isActive) {
                renderer.renderFrame()
                val metrics = renderer.getMetrics()
                onFrame(metrics)
                // Frame pacing handled by Choreographer in production
            }
        }
    }
}