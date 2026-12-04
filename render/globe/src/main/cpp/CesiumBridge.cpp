#include <jni.h>
#include <CesiumGlobeAnchor.h>
#include <CesiumGeospatial/GlobeAnchor.h>
#include <CesiumGeospatial/Ellipsoid.h>
#include <Cesium3DTilesSelection/Tileset.h>
#include <CesiumAsync/AsyncSystem.h>
#include <CesiumAsync/IAssetAccessor.h>
#include <CesiumAsync/IAssetRequest.h>
#include <CesiumAsync/IAssetResponse.h>
#include <CesiumUtility/JsonValue.h>
#include <CesiumUtility/Uri.h>
#include <memory>
#include <vector>
#include <string>
#include <mutex>
#include <unordered_map>

extern "C" {

// Forward declarations
class GlobeRenderer;
class LayerManager;
class EntityLayer;

// Global renderer instance (single globe per process)
static std::unique_ptr<GlobeRenderer> g_renderer;
static std::mutex g_renderer_mutex;

// Initialize the globe renderer
JNIEXPORT jlong JNICALL
Java_org_aether_render_globe_CesiumGlobeRenderer_nativeInit(
    JNIEnv* env,
    jobject /* this */,
    jobject assetAccessor,
    jstring cacheDirectory,
    jdoubleArray initialCamera) {

    std::lock_guard<std::mutex> lock(g_renderer_mutex);
    
    if (g_renderer) {
        return reinterpret_cast<jlong>(g_renderer.get());
    }

    // Convert cache directory
    const char* cacheDirChars = env->GetStringUTFChars(cacheDirectory, nullptr);
    std::string cacheDir(cacheDirChars);
    env->ReleaseStringUTFChars(cacheDirectory, cacheDirChars);

    // Convert initial camera
    jdouble* cameraArray = env->GetDoubleArrayElements(initialCamera, nullptr);
    jsize cameraLength = env->GetArrayLength(initialCamera);
    
    CesiumGeospatial::Cartographic initialPosition;
    if (cameraLength >= 3) {
        initialPosition = CesiumGeospatial::Cartographic(
            cameraArray[0],  // longitude
            cameraArray[1],  // latitude
            cameraArray[2]   // height
        );
    }
    env->ReleaseDoubleArrayElements(initialCamera, cameraArray, JNI_ABORT);

    // Create asset accessor wrapper
    auto assetAccessorWrapper = std::make_shared<AndroidAssetAccessor>(env, assetAccessor);

    // Create async system
    auto asyncSystem = std::make_shared<CesiumAsync::AsyncSystem>();

    // Create globe renderer
    g_renderer = std::make_unique<GlobeRenderer>(
        asyncSystem,
        assetAccessorWrapper,
        cacheDir,
        initialPosition
    );

    return reinterpret_cast<jlong>(g_renderer.get());
}

// Destroy the globe renderer
JNIEXPORT void JNICALL
Java_org_aether_render_globe_CesiumGlobeRenderer_nativeDestroy(
    JNIEnv* env,
    jobject /* this */,
    jlong rendererHandle) {

    std::lock_guard<std::mutex> lock(g_renderer_mutex);
    if (reinterpret_cast<GlobeRenderer*>(rendererHandle) == g_renderer.get()) {
        g_renderer.reset();
    }
}

// Update camera
JNIEXPORT void JNICALL
Java_org_aether_render_globe_CesiumGlobeRenderer_nativeUpdateCamera(
    JNIEnv* env,
    jobject /* this */,
    jlong rendererHandle,
    jdoubleArray camera) {

    auto renderer = reinterpret_cast<GlobeRenderer*>(rendererHandle);
    if (!renderer) return;

    jdouble* cameraArray = env->GetDoubleArrayElements(camera, nullptr);
    jsize cameraLength = env->GetArrayLength(camera);
    
    if (cameraLength >= 6) {
        CesiumGeospatial::Cartographic position(
            cameraArray[0],  // longitude
            cameraArray[1],  // latitude
            cameraArray[2]   // height
        );
        double heading = cameraArray[3];
        double pitch = cameraArray[4];
        double roll = cameraArray[5];
        
        renderer->updateCamera(position, heading, pitch, roll);
    }
    env->ReleaseDoubleArrayElements(camera, cameraArray, JNI_ABORT);
}

// Render frame
JNIEXPORT void JNICALL
Java_org_aether_render_globe_CesiumGlobeRenderer_nativeRenderFrame(
    JNIEnv* env,
    jobject /* this */,
    jlong rendererHandle) {

    auto renderer = reinterpret_cast<GlobeRenderer*>(rendererHandle);
    if (renderer) {
        renderer->renderFrame();
    }
}

// Add layer
JNIEXPORT jlong JNICALL
Java_org_aether_render_globe_CesiumGlobeRenderer_nativeAddLayer(
    JNIEnv* env,
    jobject /* this */,
    jlong rendererHandle,
    jstring layerType,
    jstring layerUrl,
    jstring layerOptions) {

    auto renderer = reinterpret_cast<GlobeRenderer*>(rendererHandle);
    if (!renderer) return 0;

    const char* typeChars = env->GetStringUTFChars(layerType, nullptr);
    const char* urlChars = env->GetStringUTFChars(layerUrl, nullptr);
    const char* optionsChars = env->GetStringUTFChars(layerOptions, nullptr);

    std::string type(typeChars);
    std::string url(urlChars);
    std::string options(optionsChars);

    env->ReleaseStringUTFChars(layerType, typeChars);
    env->ReleaseStringUTFChars(layerUrl, urlChars);
    env->ReleaseStringUTFChars(layerOptions, optionsChars);

    return renderer->addLayer(type, url, options);
}

// Remove layer
JNIEXPORT void JNICALL
Java_org_aether_render_globe_CesiumGlobeRenderer_nativeRemoveLayer(
    JNIEnv* env,
    jobject /* this */,
    jlong rendererHandle,
    jlong layerHandle) {

    auto renderer = reinterpret_cast<GlobeRenderer*>(rendererHandle);
    if (renderer) {
        renderer->removeLayer(layerHandle);
    }
}

// Update layer visibility
JNIEXPORT void JNICALL
Java_org_aether_render_globe_CesiumGlobeRenderer_nativeSetLayerVisible(
    JNIEnv* env,
    jobject /* this */,
    jlong rendererHandle,
    jlong layerHandle,
    jboolean visible) {

    auto renderer = reinterpret_cast<GlobeRenderer*>(rendererHandle);
    if (renderer) {
        renderer->setLayerVisible(layerHandle, visible);
    }
}

// Add entity
JNIEXPORT jlong JNICALL
Java_org_aether_render_globe_CesiumGlobeRenderer_nativeAddEntity(
    JNIEnv* env,
    jobject /* this */,
    jlong rendererHandle,
    jstring entityId,
    jdouble longitude,
    jdouble latitude,
    jdouble height,
    jstring modelUrl,
    jdoubleArray orientation) {

    auto renderer = reinterpret_cast<GlobeRenderer*>(rendererHandle);
    if (!renderer) return 0;

    const char* idChars = env->GetStringUTFChars(entityId, nullptr);
    const char* modelChars = env->GetStringUTFChars(modelUrl, nullptr);
    
    std::string id(idChars);
    std::string model(modelChars);
    
    env->ReleaseStringUTFChars(entityId, idChars);
    env->ReleaseStringUTFChars(modelUrl, modelChars);

    CesiumGeospatial::Cartographic position(longitude, latitude, height);
    
    CesiumGeospatial::HeadingPitchRoll orientationHPR(0, 0, 0);
    if (orientation) {
        jdouble* orientArray = env->GetDoubleArrayElements(orientation, nullptr);
        jsize orientLength = env->GetArrayLength(orientation);
        if (orientLength >= 3) {
            orientationHPR = CesiumGeospatial::HeadingPitchRoll(
                orientArray[0], orientArray[1], orientArray[2]
            );
        }
        env->ReleaseDoubleArrayElements(orientation, orientArray, JNI_ABORT);
    }

    return renderer->addEntity(id, position, model, orientationHPR);
}

// Update entity position
JNIEXPORT void JNICALL
Java_org_aether_render_globe_CesiumGlobeRenderer_nativeUpdateEntity(
    JNIEnv* env,
    jobject /* this */,
    jlong rendererHandle,
    jlong entityHandle,
    jdouble longitude,
    jdouble latitude,
    jdouble height,
    jdoubleArray orientation) {

    auto renderer = reinterpret_cast<GlobeRenderer*>(rendererHandle);
    if (!renderer) return;

    CesiumGeospatial::Cartographic position(longitude, latitude, height);
    
    CesiumGeospatial::HeadingPitchRoll orientationHPR(0, 0, 0);
    if (orientation) {
        jdouble* orientArray = env->GetDoubleArrayElements(orientation, nullptr);
        jsize orientLength = env->GetArrayLength(orientation);
        if (orientLength >= 3) {
            orientationHPR = CesiumGeospatial::HeadingPitchRoll(
                orientArray[0], orientArray[1], orientArray[2]
            );
        }
        env->ReleaseDoubleArrayElements(orientation, orientArray, JNI_ABORT);
    }

    renderer->updateEntity(entityHandle, position, orientationHPR);
}

// Remove entity
JNIEXPORT void JNICALL
Java_org_aether_render_globe_CesiumGlobeRenderer_nativeRemoveEntity(
    JNIEnv* env,
    jobject /* this */,
    jlong rendererHandle,
    jlong entityHandle) {

    auto renderer = reinterpret_cast<GlobeRenderer*>(rendererHandle);
    if (renderer) {
        renderer->removeEntity(entityHandle);
    }
}

// Pick entity at screen coordinates
JNIEXPORT jstring JNICALL
Java_org_aether_render_globe_CesiumGlobeRenderer_nativePickEntity(
    JNIEnv* env,
    jobject /* this */,
    jlong rendererHandle,
    jint x,
    jint y) {

    auto renderer = reinterpret_cast<GlobeRenderer*>(rendererHandle);
    if (!renderer) return env->NewStringUTF("");

    std::string entityId = renderer->pickEntity(x, y);
    return env->NewStringUTF(entityId.c_str());
}

// Get performance metrics
JNIEXPORT jdoubleArray JNICALL
Java_org_aether_render_globe_CesiumGlobeRenderer_nativeGetMetrics(
    JNIEnv* env,
    jobject /* this */,
    jlong rendererHandle) {

    auto renderer = reinterpret_cast<GlobeRenderer*>(rendererHandle);
    if (!renderer) return env->NewDoubleArray(0);

    auto metrics = renderer->getMetrics();
    jdoubleArray result = env->NewDoubleArray(metrics.size());
    env->SetDoubleArrayRegion(result, 0, metrics.size(), metrics.data());
    return result;
}

} // extern "C"

// Android Asset Accessor wrapper
class AndroidAssetAccessor : public CesiumAsync::IAssetAccessor {
public:
    AndroidAssetAccessor(JNIEnv* env, jobject assetAccessor)
        : env_(env), assetAccessor_(env->NewGlobalRef(assetAccessor)) {
        clazz_ = env->GetObjectClass(assetAccessor_);
        methodGet_ = env->GetMethodID(clazz_, "get", "(Ljava/lang/String;)Lorg/aether/render/globe/AssetRequest;");
    }

    ~AndroidAssetAccessor() {
        env_->DeleteGlobalRef(assetAccessor_);
    }

    virtual std::shared_ptr<CesiumAsync::IAssetRequest> get(const CesiumAsync::AsyncSystem& asyncSystem, const std::string& url) override {
        // Implementation would call Java asset accessor
        return std::make_shared<AndroidAssetRequest>(asyncSystem, url);
    }

private:
    JNIEnv* env_;
    jobject assetAccessor_;
    jclass clazz_;
    jmethodID methodGet_;
};

class AndroidAssetRequest : public CesiumAsync::IAssetRequest {
public:
    AndroidAssetRequest(const CesiumAsync::AsyncSystem& asyncSystem, const std::string& url)
        : asyncSystem_(asyncSystem), url_(url) {}

    virtual void start() override {
        // Start the request
    }

    virtual void cancel() override {
        // Cancel the request
    }

private:
    CesiumAsync::AsyncSystem asyncSystem_;
    std::string url_;
};
