@echo off
REM Gradle wrapper script for Windows
REM This script downloads the Gradle wrapper if not present

set GRADLE_VERSION=8.5
set DIST_URL=https://services.gradle.org/distributions/gradle-%GRADLE_VERSION%-bin.zip
set WRAPPER_DIR=gradle\wrapper
set WRAPPER_JAR=%WRAPPER_DIR%\gradle-wrapper.jar
set WRAPPER_PROPERTIES=%WRAPPER_DIR%\gradle-wrapper.properties

REM Create wrapper directory if not exists
if not exist "%WRAPPER_DIR%" mkdir "%WRAPPER_DIR%"

REM Download wrapper JAR if not present
if not exist "%WRAPPER_JAR%" (
    echo Downloading Gradle wrapper JAR...
    REM Use gradle command to generate wrapper if available
    where gradle >nul 2>nul
    if %ERRORLEVEL% EQU 0 (
        gradle wrapper --gradle-version %GRADLE_VERSION%
    ) else (
        echo Gradle not found. Please install Gradle %GRADLE_VERSION% or run:
        echo   gradlew.bat wrapper --gradle-version %GRADLE_VERSION%
        echo.
        echo Or download manually from:
        echo   %DIST_URL%
        exit /b 1
    )
)

REM Execute gradle wrapper
java -cp "%WRAPPER_JAR%" org.gradle.wrapper.GradleWrapperMain %*