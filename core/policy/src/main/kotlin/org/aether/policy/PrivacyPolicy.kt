package org.aether.policy

import org.aether.model.PrivacyClass
import org.aether.model.LicenseTag
import kotlinx.serialization.Serializable

/**
 * Privacy classes per §5.4 - MANDATORY on every record
 * Enforced by ingest pipeline (LC-9)
 */
@Serializable
enum class PrivacyClassPolicy(
    override val ordinal: Int,
    val displayName: String,
    val description: String,
    val allowsFollow: Boolean,
    val allowsAlertsKeyedToEntity: Boolean,
    val allowsStorage: Boolean,
    val requiresUserConsentForExport: Boolean
) : PrivacyClass() {
    PUBLIC(1, "Public", "Public, non-personal data (quakes, fires, satellites, most aircraft/vessels)",
        allowsFollow = true, allowsAlertsKeyedToEntity = true, allowsStorage = true, requiresUserConsentForExport = false)
    PUBLIC_SENSITIVE(2, "Public Sensitive", "Public but alerts/following could enable harm (sensitive aircraft/vessels, emergency assets)",
        allowsFollow = false, allowsAlertsKeyedToEntity = false, allowsStorage = true, requiresUserConsentForExport = false)
    USER_PRIVATE(3, "User Private", "User-owned sensor data (camera frames, audio, IMU traces)",
        allowsFollow = false, allowsAlertsKeyedToEntity = false, allowsStorage = true, requiresUserConsentForExport = true)
    PERSON_EPHEMERAL(4, "Person Ephemeral", "Detections of people (anonymous session-scoped track IDs only)",
        allowsFollow = false, allowsAlertsKeyedToEntity = false, allowsStorage = false, requiresUserConsentForExport = false)

    override fun toString(): String = displayName

    fun canFollow(): Boolean = allowsFollow
    fun canAlertOnEntity(): Boolean = allowsAlertsKeyedToEntity
    fun canStore(): Boolean = allowsStorage
    fun needsExportConsent(): Boolean = requiresUserConsentForExport

    companion object {
        fun fromProto(proto: PrivacyClass): PrivacyClassPolicy = when (proto) {
            PrivacyClass.PUBLIC -> PUBLIC
            PrivacyClass.PUBLIC_SENSITIVE -> PUBLIC_SENSITIVE
            PrivacyClass.USER_PRIVATE -> USER_PRIVATE
            PrivacyClass.PERSON_EPHEMERAL -> PERSON_EPHEMERAL
            else -> throw IllegalArgumentException("Unknown PrivacyClass: $proto")
        }
    }
}

/**
 * License tags per §6 - MANDATORY on every record
 * Enforced by ingest pipeline (LC-9)
 */
@Serializable
enum class LicenseTagPolicy(
    override val ordinal: Int,
    val displayName: String,
    val requiresAttribution: Boolean,
    val commercialUsePermitted: Boolean,
    val redistributionPermitted: Boolean,
    val requiresGateG8Signoff: Boolean
) : LicenseTag() {
    APACHE_2_0(1, "Apache 2.0", true, true, true, false)
    MIT(2, "MIT", true, true, true, false)
    BSD_3_CLAUSE(3, "BSD 3-Clause", true, true, true, false)
    ODBL(4, "ODbL (OpenStreetMap)", true, true, true, true)  // Share-alike requires review
    CC_BY_4_0(5, "CC BY 4.0", true, true, true, false)
    CC_BY_SA_4_0(6, "CC BY-SA 4.0", true, true, true, true)  // Share-alike requires review
    PUBLIC_DOMAIN(7, "Public Domain", false, true, true, false)
    FAIR_USE(8, "Fair Use (Aggregator-side only)", true, false, false, true)
    PROPRIETARY_RESTRICTED(9, "Proprietary/Restricted", true, false, false, true)
    CUSTOM(10, "Custom (see license_text)", true, false, false, true)

    fun canShipInRelease(): Boolean = !requiresGateG8Signoff || GateG8Registry.isApproved(this)

    companion object {
        fun fromProto(proto: LicenseTag): LicenseTagPolicy = when (proto) {
            LicenseTag.APACHE_2_0 -> APACHE_2_0
            LicenseTag.MIT -> MIT
            LicenseTag.BSD_3_CLAUSE -> BSD_3_CLAUSE
            LicenseTag.ODBL -> ODBL
            LicenseTag.CC_BY_4_0 -> CC_BY_4_0
            LicenseTag.CC_BY_SA_4_0 -> CC_BY_SA_4_0
            LicenseTag.PUBLIC_DOMAIN -> PUBLIC_DOMAIN
            LicenseTag.FAIR_USE -> FAIR_USE
            LicenseTag.PROPRIETARY_RESTRICTED -> PROPRIETARY_RESTRICTED
            LicenseTag.CUSTOM -> CUSTOM
            else -> throw IllegalArgumentException("Unknown LicenseTag: $proto")
        }
    }
}

/**
 * Gate G8 Registry - tracks license approvals per §6, §25.5
 * In production, this would be backed by a signed configuration file
 */
object GateG8Registry {
    // In reality, loaded from signed config at build time
    private val approvedLicenses = mutableSetOf<LicenseTagPolicy>(
        LicenseTagPolicy.APACHE_2_0,
        LicenseTagPolicy.MIT,
        LicenseTagPolicy.BSD_3_CLAUSE,
        LicenseTagPolicy.PUBLIC_DOMAIN
    )

    private val approvedSources = mutableMapOf<String, LicenseApproval>()

    data class LicenseApproval(
        val sourceId: String,
        val license: LicenseTagPolicy,
        val productId: String,
        val documentationUrl: String,
        val accessProtocol: String,
        val authentication: String,
        val quotas: String,
        val coverage: String,
        val cadence: String,
        val attribution: String,
        val storageRedistributionRights: String,
        val commercialUseStatus: String,
        val privacyClass: PrivacyClassPolicy,
        val retention: String,
        val fallbackSourceId: String?,
        val approvedBy: String,
        val approvedDate: String
    )

    fun isApproved(license: LicenseTagPolicy): Boolean = approvedLicenses.contains(license)

    fun isSourceApproved(sourceId: String): Boolean = approvedSources.containsKey(sourceId)

    fun approveSource(approval: LicenseApproval) {
        approvedSources[approval.sourceId] = approval
        if (!approvedLicenses.contains(approval.license)) {
            approvedLicenses.add(approval.license)
        }
    }

    fun getSourceApproval(sourceId: String): LicenseApproval? = approvedSources[sourceId]

    fun revokeSource(sourceId: String) {
        approvedSources.remove(sourceId)
    }

    fun getAllApprovedSources(): List<LicenseApproval> = approvedSources.values.toList()
}

/**
 * Hard exclusions per §3.5 - enforced by dependency denylist and lint
 * These are PERMANENT - not toggles, absent from codebase
 */
object HardExclusions {
    private val excludedClasses = setOf(
        "com.google.mlkit.vision.face.FaceDetector",
        "com.google.mlkit.vision.barcode.BarcodeScanner",
        "com.google.mlkit.vision.text.TextRecognizer",
        "org.openalpr.OpenALPR",
        "com.platerecognizer.PlateRecognizer"
    )

    private val excludedPackages = setOf(
        "com.google.mlkit.face",
        "com.google.mlkit.barcode",
        "com.google.mlkit.text",
        "org.openalpr",
        "com.platerecognizer"
    )

    fun isExcluded(className: String): Boolean {
        return excludedClasses.contains(className) ||
               excludedPackages.any { className.startsWith(it) }
    }

    fun isExcludedPackage(packageName: String): Boolean {
        return excludedPackages.any { packageName.startsWith(it) }
    }

    fun checkDependency(group: String, artifact: String): Boolean {
        val coord = "$group:$artifact"
        val denylist = listOf(
            "com.google.mlkit:face-detection",
            "com.google.mlkit:barcode-scanning",
            "com.google.mlkit:text-recognition",
            "com.google.mlkit:face-detection:16.0.0",
            "com.google.mlkit:barcode-scanning:16.0.0",
            "com.google.mlkit:text-recognition:16.0.0",
            "org.openalpr:openalpr",
            "com.platerecognizer:plate-recognizer"
        )
        return denylist.any { coord.contains(it) }
    }
}

/**
 * Privacy class mapping per §25.3
 */
object PrivacyClassMapping {
    fun mapSourceToPrivacyClass(sourceId: String, dataType: String): PrivacyClassPolicy {
        return when {
            sourceId.startsWith("user-camera") || sourceId.startsWith("user-sensor") -> PrivacyClassPolicy.USER_PRIVATE
            sourceId.startsWith("person-detection") -> PrivacyClassPolicy.PERSON_EPHEMERAL
            sourceId in setOf("adsb-emergency", "ais-protected", "emergency-assets") -> PrivacyClassPolicy.PUBLIC_SENSITIVE
            else -> PrivacyClassPolicy.PUBLIC
        }
    }

    fun validatePrivacyClass(sourceId: String, declaredClass: PrivacyClassPolicy): Boolean {
        val expected = mapSourceToPrivacyClass(sourceId, "")
        return declaredClass == expected
    }
}