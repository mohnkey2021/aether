package org.aether.policy.lint

import org.gradle.api.Project
import org.gradle.api.tasks.TaskAction
import org.gradle.api.DefaultTask
import org.gradle.api.file.ConfigurableFileCollection
import org.gradle.api.provider.Property
import java.io.File

/**
 * Denylist lint check - fails build if prohibited dependencies are found
 * Per §3.5, §4.3: face recognition, plate recognition, device tracking libraries
 */
open class DenylistCheckTask : DefaultTask() {
    @get:InputFiles
    var configurations: ConfigurableFileCollection = project.configurations.create("denylistCheck").apply {
        setFrom(project.configurations.getByName("runtimeClasspath"))
    }

    @get:Input
    var failOnViolation: Property<Boolean> = project.objects.property(Boolean::class.java).apply { convention(true) }

    @TaskAction
    fun check() {
        val denylist = listOf(
            // Face recognition
            "com.google.mlkit:face-detection",
            "com.google.android.gms:play-services-mlkit-face-detection",
            "com.google.mlkit:face-detection-common",
            // License plate recognition
            "com.google.mlkit:barcode-scanning",
            "org.openalpr:openalpr",
            "com.platerecognizer:plate-recognizer",
            // Device/person tracking
            "com.google.android.gms:play-services-nearby",
            "com.google.android.gms:play-services-location",  // Fine-grained location tracking
            // Biometric identification
            "androidx.biometric:biometric",
            // Network tracking/sniffing
            "com.jcraft:jsch",
            "org.jpcap:jpcap",
            "org.pcap4j:pcap4j-core"
        )

        val violations = mutableListOf<String>()
        configurations.files.forEach { file ->
            if (file.name.endsWith(".jar") || file.name.endsWith(".aar")) {
                denylist.forEach { banned ->
                    if (file.name.contains(banned.replace(":", "-").replace(".", "-"))) {
                        violations.add("${file.name} (matches $banned)")
                    }
                }
            }
        }

        if (violations.isNotEmpty()) {
            val message = "Denylist violations found (hard exclusions per §3.5):\n${violations.joinToString("\n")}"
            if (failOnViolation.get()) {
                throw RuntimeException(message)
            } else {
                logger.warn(message)
            }
        } else {
            logger.lifecycle("Denylist check passed: no prohibited dependencies found")
        }
    }
}

/**
 * Gradle plugin to apply denylist check to all modules
 */
class DenylistPlugin : org.gradle.api.Plugin<Project> {
    override fun apply(project: Project) {
        project.tasks.register("denylistCheck", DenylistCheckTask::class.java) {
            group = "verification"
            description = "Checks for prohibited dependencies (face/plate recognition, device tracking)"
        }
        project.tasks.named("check") {
            dependsOn("denylistCheck")
        }
    }
}

/**
 * Source adapter contract validation per §5.5, §21
 * Validates that adapters implement mandatory fields and methods
 */
class SourceAdapterValidator {
    companion object {
        fun validateAdapter(adapterClass: Class<*>): ValidationResult {
            val errors = mutableListOf<String>()
            val warnings = mutableListOf<String>()

            // Check mandatory fields
            val mandatoryFields = listOf("id", "license", "privacyClass", "freshnessSla")
            mandatoryFields.forEach { fieldName ->
                try {
                    val field = adapterClass.getDeclaredField(fieldName)
                    field.isAccessible = true
                    val value = field.get(null)
                    if (value == null) {
                        errors.add("Mandatory field '$fieldName' is null")
                    }
                } catch (e: NoSuchFieldException) {
                    errors.add("Mandatory field '$fieldName' not found")
                } catch (e: Exception) {
                    warnings.add("Could not validate field '$fieldName': ${e.message}")
                }
            }

            // Check mandatory methods
            val mandatoryMethods = listOf("stream", "backfill", "health", "discoverCapabilities")
            mandatoryMethods.forEach { methodName ->
                val hasMethod = adapterClass.declaredMethods.any { it.name == methodName }
                if (!hasMethod) {
                    warnings.add("Method '$methodName' not implemented (may be unsupported capability)")
                }
            }

            // Check capability declaration
            try {
                val capsField = adapterClass.getDeclaredField("capabilities")
                capsField.isAccessible = true
                val caps = capsField.get(null) as? Set<*>
                if (caps == null || caps.isEmpty()) {
                    warnings.add("No capabilities declared - adapter may not be usable")
                }
            } catch (e: Exception) {
                warnings.add("Could not validate capabilities field")
            }

            return ValidationResult(errors, warnings)
        }

        data class ValidationResult(
            val errors: List<String>,
            val warnings: List<String>
        ) {
            val isValid: Boolean get() = errors.isEmpty()
            val hasWarnings: Boolean get() = warnings.isNotEmpty()
        }
    }
}

/**
 * Observation validation per §21.2, LC-9
 * Ingest path rejects records without provenance or license tags
 */
class ObservationValidator {
    companion object {
        fun validate(observation: org.aether.model.Observation): ValidationResult {
            val errors = mutableListOf<String>()

            if (observation.provenance == null) {
                errors.add("Missing mandatory provenance (LC-9 violation)")
            } else {
                if (observation.provenance.sourceId.isBlank()) errors.add("Provenance.source_id is blank")
                if (observation.provenance.tObserved == null) errors.add("Provenance.t_observed is missing")
                if (observation.provenance.tIngested == null) errors.add("Provenance.t_ingested is missing")
            }

            if (observation.license == null) {
                errors.add("Missing mandatory license tag (LC-9 violation)")
            } else if (observation.license.tag == org.aether.model.LicenseTag.LICENSE_TAG_UNSPECIFIED) {
                errors.add("License tag is UNSPECIFIED")
            }

            if (observation.privacyClass == org.aether.model.PrivacyClass.PRIVACY_CLASS_UNSPECIFIED) {
                errors.add("Privacy class is UNSPECIFIED")
            }

            if (observation.tEvent == null) errors.add("t_event is missing (bitemporal requirement)")
            if (observation.tObserved == null) errors.add("t_observed is missing")
            if (observation.tIngested == null) errors.add("t_ingested is missing")

            if (observation.geometry == null && observation.polygon == null) {
                errors.add("Geometry or polygon is required")
            }

            if (observation.uncertainty == null) {
                errors.add("Uncertainty is mandatory (never omitted per §5.3)")
            }

            if (observation.h3Cells.isEmpty()) {
                errors.add("At least one H3 cell required (resolutions 5, 7, 9)")
            }

            return ValidationResult(errors)
        }

        data class ValidationResult(val errors: List<String>) {
            val isValid: Boolean get() = errors.isEmpty()
        }
    }
}