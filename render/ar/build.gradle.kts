plugins {
    id("com.android.library")
    id("org.jetbrains.kotlin.android")
    id("org.jetbrains.kotlin.plugin.serialization")
}

android {
    namespace = "org.aether.render.ar"
    compileSdk = 34

    defaultConfig {
        minSdk = 29
        targetSdk = 34
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }

    kotlinOptions {
        jvmTarget = "17"
    }

    buildFeatures {
        compose = true
    }

    composeOptions {
        kotlinCompilerExtensionVersion = "1.5.11"
    }
}

dependencies {
    implementation(project(":core:model"))
    implementation(project(":core:common"))
    implementation(project(":core:policy"))
    implementation(project(":core:store"))
    implementation(project(":engine:fusion"))
    implementation(project(":render:globe"))
    implementation(project(":sensors:phone"))

    // ARCore
    implementation("com.google.ar:core:1.38.0")
    // Sceneform deprecated - using ARCore directly
    // implementation("com.google.ar.sceneform:core:1.17.1")
    // implementation("com.google.ar.sceneform:ux:1.17.1")

    // Sensors
    implementation("androidx.lifecycle:lifecycle-runtime-ktx:2.7.0")

    // Compose
    val composeBom = platform("androidx.compose:compose-bom:2024.04.01")
    implementation(composeBom)
    implementation("androidx.compose.ui:ui")
    implementation("androidx.compose.ui:ui-graphics")
    implementation("androidx.compose.material3:material3")

    // Coroutines
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-android:1.7.3")

    // SGP4 for satellite propagation - using lighter alternative
    // implementation("org.orekit:orekit:12.0.1")

    // Testing
    testImplementation("org.junit.jupiter:junit-jupiter:5.10.2")
    testImplementation("com.google.truth:truth:1.1.5")
}