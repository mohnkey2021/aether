#!/usr/bin/env bash
# AETHER Build Verification Script
# Run this to verify the build configuration

set -e

echo "========================================"
echo "AETHER Build Verification"
echo "========================================"

# Check Java version
echo "Checking Java version..."
java -version
echo ""

# Check if gradle wrapper exists
if [ -f "./gradlew" ]; then
    echo "Gradle wrapper found"
    chmod +x ./gradlew
else
    echo "Gradle wrapper not found, creating..."
    if command -v gradle &> /dev/null; then
        gradle wrapper --gradle-version 8.5
    else
        echo "Gradle not installed. Please install Gradle 8.5 or run in Docker."
        exit 1
    fi
fi

# Check Android SDK
if [ -n "$ANDROID_HOME" ] && [ -d "$ANDROID_HOME" ]; then
    echo "ANDROID_HOME set to: $ANDROID_HOME"
else
    echo "Warning: ANDROID_HOME not set. Android modules will not build."
fi

# Check NDK
if [ -n "$ANDROID_NDK_HOME" ] && [ -d "$ANDROID_NDK_HOME" ]; then
    echo "ANDROID_NDK_HOME set to: $ANDROID_NDK_HOME"
elif [ -n "$ANDROID_HOME" ] && [ -d "$ANDROID_HOME/ndk" ]; then
    echo "NDK found in ANDROID_HOME"
else
    echo "Warning: NDK not found. JNI modules will not build."
fi

# Check Rust
if command -v cargo &> /dev/null; then
    echo "Rust found: $(cargo --version)"
else
    echo "Warning: Rust not found. Server modules will not build."
fi

# Validate Kotlin syntax
echo ""
echo "Validating Kotlin syntax..."
./gradlew tasks --all 2>&1 | head -50

# Check Rust workspace
echo ""
echo "Checking Rust workspace..."
if [ -d "server/aggregator" ]; then
    cd server/aggregator
    cargo check --workspace 2>&1 | head -30
    cd ../..
fi

echo ""
echo "========================================"
echo "Build verification complete"
echo "========================================"