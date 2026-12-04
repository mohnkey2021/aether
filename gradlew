#!/bin/bash
# Gradle wrapper script for Unix/macOS
# This script downloads the Gradle wrapper if not present

set -e

GRADLE_VERSION="8.5"
DIST_URL="https://services.gradle.org/distributions/gradle-${GRADLE_VERSION}-bin.zip"
WRAPPER_DIR="gradle/wrapper"
WRAPPER_JAR="${WRAPPER_DIR}/gradle-wrapper.jar"
WRAPPER_PROPERTIES="${WRAPPER_DIR}/gradle-wrapper.properties"

# Create wrapper directory if not exists
mkdir -p "${WRAPPER_DIR}"

# Download wrapper JAR if not present
if [ ! -f "${WRAPPER_JAR}" ]; then
    echo "Downloading Gradle wrapper JAR..."
    # Use a small embedded wrapper or download from gradle
    # For now, we'll use the gradle command to generate it
    if command -v gradle &> /dev/null; then
        gradle wrapper --gradle-version "${GRADLE_VERSION}"
    else
        echo "Gradle not found. Please install Gradle ${GRADLE_VERSION} or run:"
        echo "  ./gradlew wrapper --gradle-version ${GRADLE_VERSION}"
        echo ""
        echo "Or download manually from:"
        echo "  ${DIST_URL}"
        exit 1
    fi
fi

# Execute gradle wrapper
exec java -cp "${WRAPPER_JAR}" org.gradle.wrapper.GradleWrapperMain "$@"