# AETHER Build Environment
# Multi-stage Dockerfile for building Android client + Rust aggregator

# =============================================================================
# Stage 1: Android Build Environment
# =============================================================================
FROM ubuntu:22.04 AS android-builder

ENV DEBIAN_FRONTEND=noninteractive
ENV ANDROID_HOME=/opt/android-sdk
ENV ANDROID_SDK_ROOT=/opt/android-sdk
ENV PATH=${PATH}:${ANDROID_HOME}/cmdline-tools/latest/bin:${ANDROID_HOME}/platform-tools:${ANDROID_HOME}/emulator

# Install dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jdk-headless \
    wget unzip git python3 python3-pip \
    libc6-dev libstdc++6 \
    && rm -rf /var/lib/apt/lists/*

# Download Android Command Line Tools
RUN mkdir -p ${ANDROID_HOME}/cmdline-tools && \
    wget -q https://dl.google.com/android/repository/commandlinetools-linux-11076708_latest.zip -O /tmp/cmdline-tools.zip && \
    unzip -q /tmp/cmdline-tools.zip -d ${ANDROID_HOME}/cmdline-tools && \
    mv ${ANDROID_HOME}/cmdline-tools/cmdline-tools ${ANDROID_HOME}/cmdline-tools/latest && \
    rm /tmp/cmdline-tools.zip

# Accept licenses and install SDK components
RUN yes | ${ANDROID_HOME}/cmdline-tools/latest/bin/sdkmanager --licenses && \
    ${ANDROID_HOME}/cmdline-tools/latest/bin/sdkmanager \
    "platforms;android-34" \
    "build-tools;34.0.0" \
    "ndk;26.1.10909125" \
    "cmake;3.22.1" \
    "platform-tools"

# Install Gradle
ENV GRADLE_VERSION=8.9
RUN wget -q https://services.gradle.org/distributions/gradle-${GRADLE_VERSION}-bin.zip -O /tmp/gradle.zip && \
    unzip -q /tmp/gradle.zip -d /opt && \
    ln -s /opt/gradle-${GRADLE_VERSION}/bin/gradle /usr/local/bin/gradle && \
    rm /tmp/gradle.zip

WORKDIR /aether

# =============================================================================
# Stage 2: Rust Build Environment  
# =============================================================================
FROM rust:1.77-slim AS rust-builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config libssl-dev libpq-dev protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /aether/server/aggregator

# =============================================================================
# Stage 3: Combined Build
# =============================================================================
FROM android-builder AS full-builder

# Copy Rust toolchain from rust-builder
COPY --from=rust-builder /usr/local/cargo /usr/local/cargo
COPY --from=rust-builder /usr/local/rustup /usr/local/rustup
ENV PATH=${PATH}:/usr/local/cargo/bin

# Copy source code
COPY . .

# Build Android modules
RUN gradle assembleDebug --no-daemon -x test

# Build Rust workspace
WORKDIR /aether/server/aggregator
RUN cargo build --release --workspace

# Run tests
WORKDIR /aether
RUN gradle testDebugUnitTest --no-daemon

# =============================================================================
# Stage 4: Runtime Image (for device testing)
# =============================================================================
FROM ubuntu:22.04 AS runtime

ENV DEBIAN_FRONTEND=noninteractive
ENV ANDROID_HOME=/opt/android-sdk

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    adb \
    && rm -rf /var/lib/apt/lists/*

# Copy built artifacts
COPY --from=full-builder /aether/app/build/outputs/apk/debug/app-debug.apk /artifacts/app-debug.apk
COPY --from=full-builder /aether/server/aggregator/target/release /artifacts/aggregator/

WORKDIR /artifacts

CMD ["echo", "Build artifacts ready in /artifacts"]