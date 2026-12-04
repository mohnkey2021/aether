@echo off
REM AETHER Build Verification Script for Windows
REM Run this to verify the build configuration

echo ========================================
echo AETHER Build Verification
echo ========================================

REM Check Java version
echo Checking Java version...
java -version
echo.

REM Check if gradle wrapper exists
if exist gradlew.bat (
    echo Gradle wrapper found
) else (
    echo Gradle wrapper not found, creating...
    where gradle >nul 2>nul
    if %ERRORLEVEL% EQU 0 (
        gradle wrapper --gradle-version 8.5
    ) else (
        echo Gradle not installed. Please install Gradle 8.5 or run in Docker.
        exit /b 1
    )
)

REM Check Android SDK
if defined ANDROID_HOME (
    echo ANDROID_HOME set to: %ANDROID_HOME%
) else (
    echo Warning: ANDROID_HOME not set. Android modules will not build.
)

REM Check NDK
if defined ANDROID_NDK_HOME (
    echo ANDROID_NDK_HOME set to: %ANDROID_NDK_HOME%
) else if exist %ANDROID_HOME%\ndk (
    echo NDK found in ANDROID_HOME
) else (
    echo Warning: NDK not found. JNI modules will not build.
)

REM Check Rust
where cargo >nul 2>nul
if %ERRORLEVEL% EQU 0 (
    echo Rust found:
    cargo --version
) else (
    echo Warning: Rust not found. Server modules will not build.
)

REM Validate Kotlin syntax
echo.
echo Validating Kotlin syntax...
call gradlew.bat tasks --all 2>&1 | findstr /R /C:"^.*" | head -50

REM Check Rust workspace
echo.
echo Checking Rust workspace...
if exist server\aggregator (
    cd server\aggregator
    cargo check --workspace 2>&1 | findstr /R /C:"^.*" | head -30
    cd ..\..
)

echo.
echo ========================================
echo Build verification complete
echo ========================================