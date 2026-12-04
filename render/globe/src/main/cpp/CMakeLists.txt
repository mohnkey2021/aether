cmake_minimum_required(VERSION 3.22.1)
project(cesium_bridge LANGUAGES CXX)

# Cesium Native include path (vendored at Gate G1)
set(CESIUM_NATIVE_INCLUDE_DIR "${CMAKE_SOURCE_DIR}/../../../cesium-native/include")
set(CESIUM_NATIVE_LIB_DIR "${CMAKE_SOURCE_DIR}/../../../cesium-native/build/android/arm64-v8a")

# Find Cesium Native library
find_library(CESIUM_NATIVE_LIB
    NAMES cesium_native
    PATHS ${CESIUM_NATIVE_LIB_DIR}
    NO_DEFAULT_PATH
)

if(NOT CESIUM_NATIVE_LIB)
    message(WARNING "Cesium Native library not found at ${CESIUM_NATIVE_LIB_DIR}. Gate G1 spike required.")
    # Create a stub for compilation
    add_library(cesium_native_stub STATIC stub.cpp)
    set(CESIUM_NATIVE_LIB cesium_native_stub)
endif()

# Bridge library
add_library(cesium_bridge SHARED
    CesiumBridge.cpp
    GlobeRenderer.cpp
    LayerManager.cpp
    EntityLayer.cpp
)

target_include_directories(cesium_bridge PRIVATE
    ${CMAKE_SOURCE_DIR}
    ${CESIUM_NATIVE_INCLUDE_DIR}
)

target_link_libraries(cesium_bridge
    ${CESIUM_NATIVE_LIB}
    android
    log
    EGL
    GLESv3
)

target_compile_features(cesium_bridge PRIVATE cxx_std_17)

# Copy Cesium Native shared lib to jniLibs
add_custom_command(TARGET cesium_bridge POST_BUILD
    COMMAND ${CMAKE_COMMAND} -E copy_if_different
        ${CESIUM_NATIVE_LIB_DIR}/libcesium_native.so
        ${CMAKE_SOURCE_DIR}/../jniLibs/arm64-v8a/libcesium_native.so
    COMMENT "Copying Cesium Native library to jniLibs"
)