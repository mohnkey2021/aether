pluginManagement {
    repositories {
        gradlePluginPortal()
        google()
        mavenCentral()
    }
    resolutionStrategy {
        eachPlugin {
            if (requested.id.id == "com.android.application" || requested.id.id == "com.android.library") {
                useModule("com.android.tools.build:gradle:8.7.0")
            }
            if (requested.id.id == "org.jetbrains.kotlin.android") {
                useModule("org.jetbrains.kotlin:kotlin-gradle-plugin:1.9.24")
            }
        }
    }
}

dependencyResolutionManagement {
    repositoriesMode.set(RepositoriesMode.PREFER_SETTINGS)
    repositories {
        google()
        mavenCentral()
        maven { url = uri("https://jitpack.io") }
    }
}

rootProject.name = "aether"

include(
    ":app",
    ":core:model",
    ":core:common",
    ":core:policy",
    ":core:store",
    ":data:sources",
    ":data:sync",
    ":engine:fusion",
    ":engine:priority",
    ":engine:vision",
    ":engine:agent",
    ":engine:voice",
    // ":render:globe",  // Excluded: missing Cesium Native (Gate G1)
    // ":render:ar",     // Excluded: Sceneform deprecated
    ":sensors:phone",
    ":sensors:ipcam",
    ":plugins:sdk",
    ":tools:replay",
    ":eval:bench"
)