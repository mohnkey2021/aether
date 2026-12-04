plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
    id("org.jetbrains.kotlin.plugin.serialization")
    id("org.jetbrains.kotlin.kapt")
    id("com.google.dagger.hilt.android") version "2.48.1"
    id("androidx.navigation.safeargs.kotlin") version "2.7.7"
}

android {
    namespace = "org.aether"
    compileSdk = 34

    defaultConfig {
        applicationId = "org.aether"
        minSdk = 29
        targetSdk = 34
        versionCode = 1
        versionName = "0.1.0"
        testInstrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
        vectorDrawables {
            useSupportLibrary = true
        }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }

    kotlinOptions {
        jvmTarget = "17"
        freeCompilerArgs += listOf(
            "-Xopt-in=kotlin.RequiresOptIn",
            "-Xopt-in=kotlinx.coroutines.ExperimentalCoroutinesApi",
            "-Xopt-in=kotlinx.serialization.ExperimentalSerializationApi"
        )
    }

    buildFeatures {
        compose = true
        viewBinding = true
        dataBinding = true
        buildConfig = true
    }

    composeOptions {
        kotlinCompilerExtensionVersion = "1.5.11"
    }

    // packagingOptions disabled due to AGP 8.7 class cast issue
    // packagingOptions {
    //     resources {
    //         excludes.add("META-INF/*.kotlin_module")
    //     }
    //     jniLibs {
    //         pickFirsts.add("libcesium_native.so")
    //         pickFirsts.add("libc++_shared.so")
    //     }
    // }

    buildTypes {
        debug {
            isDebuggable = true
            isMinifyEnabled = false
            matchingFallbacks.add("release")
        }
        release {
            isMinifyEnabled = true
            isShrinkResources = true
            proguardFiles(getDefaultProguardFile("proguard-android-optimize.txt"), "proguard-rules.pro")
            matchingFallbacks.add("debug")
        }
    }

    flavorDimensions.add("tier")
    productFlavors {
        create("tierA") {
            dimension = "tier"
            buildConfigField("String", "DEVICE_TIER", "\"A\"")
        }
        create("tierB") {
            dimension = "tier"
            buildConfigField("String", "DEVICE_TIER", "\"B\"")
        }
        create("tierC") {
            dimension = "tier"
            buildConfigField("String", "DEVICE_TIER", "\"C\"")
        }
    }
}

dependencies {
    // Core modules
    implementation(project(":core:model"))
    implementation(project(":core:common"))
    implementation(project(":core:policy"))
    implementation(project(":core:store"))
    implementation(project(":data:sources"))
    implementation(project(":data:sync"))
    implementation(project(":engine:fusion"))
    implementation(project(":engine:priority"))
    implementation(project(":engine:vision"))
    implementation(project(":engine:agent"))
    implementation(project(":engine:voice"))
    // implementation(project(":render:globe"))  // Excluded: missing Cesium Native
    // implementation(project(":render:ar"))     // Excluded: Sceneform deprecated
    implementation(project(":sensors:phone"))
    implementation(project(":sensors:ipcam"))

    // Compose BOM
    val composeBom = platform("androidx.compose:compose-bom:2024.04.01")
    implementation(composeBom)
    implementation("androidx.compose.ui:ui")
    implementation("androidx.compose.ui:ui-graphics")
    implementation("androidx.compose.ui:ui-tooling-preview")
    implementation("androidx.compose.material3:material3")
    implementation("androidx.compose.material3:material3-window-size-class")
    implementation("androidx.activity:activity-compose:1.9.0")
    implementation("androidx.lifecycle:lifecycle-runtime-compose:2.7.0")
    implementation("androidx.navigation:navigation-compose:2.7.7")

    // Hilt DI
    implementation("com.google.dagger:hilt-android:2.48.1")
    kapt("com.google.dagger:hilt-compiler:2.48.1")

    // Coroutines & Flow
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-android:1.7.3")

    // Serialization
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.6.3")
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-protobuf:1.6.3")

    // Coil for image loading
    implementation("io.coil-kt:coil-compose:2.5.0")

    // Accompanist
    implementation("com.google.accompanist:accompanist-permissions:0.32.0")
    implementation("com.google.accompanist:accompanist-systemuicontroller:0.32.0")

    // Testing
    testImplementation("org.junit.jupiter:junit-jupiter:5.10.2")
    testImplementation("com.google.truth:truth:1.1.5")
    testImplementation("org.mockito:mockito-core:5.11.0")
    testImplementation("org.mockito.kotlin:mockito-kotlin:5.1.0")
    androidTestImplementation("androidx.test.ext:junit:1.1.5")
    androidTestImplementation("androidx.test.espresso:espresso-core:3.5.1")
    androidTestImplementation("androidx.compose.ui:ui-test-junit4:1.6.5")
    androidTestImplementation("androidx.compose.ui:ui-test-manifest:1.6.5")
    debugImplementation("androidx.compose.ui:ui-tooling:1.6.5")
    debugImplementation("androidx.compose.ui:ui-tooling-preview:1.6.5")
}