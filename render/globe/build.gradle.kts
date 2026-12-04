plugins {
    id("com.android.library")
    id("org.jetbrains.kotlin.android")
    id("org.jetbrains.kotlin.plugin.serialization")
}

android {
    namespace = "org.aether.render.globe"
    compileSdk = 34

    defaultConfig {
        minSdk = 29
        targetSdk = 34
        ndk {
            abiFilters.add("arm64-v8a")
        }
        externalNativeBuild {
            cmake {
                cppFlags.add("-std=c++17 -frtti -fexceptions")
                arguments.add("-DANDROID_STL=c++_shared")
                arguments.add("-DCESIUM_NATIVE_DIR=\${projectDir}/../../../cesium-native")
            }
        }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }

    kotlinOptions {
        jvmTarget = "17"
    }

    buildFeatures {
        compose = false
    }

    externalNativeBuild {
        cmake {
            path = file("src/main/cpp/CMakeLists.txt")
            version = "3.22.1"
        }
    }

    sourceSets {
        getByName("main") {
            // jniLibs.srcDirs = listOf("src/main/jniLibs")
        }
    }
}

dependencies {
    implementation(project(":core:model"))
    implementation(project(":core:common"))
    implementation(project(":core:store"))

    // Cesium Native (vendored, Gate G1)
    // implementation(files("src/main/jniLibs/arm64-v8a/libcesium_native.so"))

    // Testing
    testImplementation("org.junit.jupiter:junit-jupiter:5.10.2")
    testImplementation("com.google.truth:truth:1.1.5")
}