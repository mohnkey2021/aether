package org.aether.store.entity

import androidx.room.Entity
import androidx.room.PrimaryKey
import androidx.room.Index
import androidx.room.ForeignKey
import org.aether.model.PrivacyClass
import org.aether.model.LicenseTag
import org.aether.model.Provenance
import org.aether.model.LicenseInfo
import org.aether.model.Uncertainty
import org.aether.model.H3Index
import org.aether.model.Wgs84Point
import org.aether.model.Wgs84Polygon
import org.aether.model.Timestamp
import org.aether.model.Observation
import org.aether.model.Entity
import org.aether.model.EntityKey
import org.aether.model.ObservationState
import org.aether.model.Zone
import org.aether.model.Score
import org.aether.model.Evidence
import org.aether.model.Action
import org.aether.common.time.Instant
import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.util.UUID

/**
 * Room entity for Observation (§5.1)
 * Includes all mandatory provenance, license, privacy fields (LC-9)
 */
@Entity(
    tableName = "observations",
    indices = [
        Index(value = ["source_id", "t_event"]),
        Index(value = ["t_ingested"]),
        Index(value = ["privacy_class"]),
        Index(value = ["h3_cell_res5"]),
        Index(value = ["h3_cell_res7"]),
        Index(value = ["h3_cell_res9"])
    ]
)
data class ObservationEntity(
    @PrimaryKey val observationId: String = UUID.randomUUID().toString(),
    val sourceId: String,
    val providerRecordId: String?,
    // Provenance (MANDATORY per LC-9)
    val provenanceSourceId: String,
    val provenanceProviderId: String,
    val provenanceDatasetId: String,
    val provenanceAdapterVersion: String,
    val provenanceRetrievalCursor: String?,
    val provenanceTObserved: Long,      // Instant epoch milliseconds
    val provenanceTIngested: Long,
    val provenanceTPublished: Long?,
    val provenanceTEvent: Long?,
    val provenanceTProcessed: Long?,
    val provenanceTransformationLineage: String?,
    val provenanceSourceVersion: String?,
    val provenanceQuality: Int,         // ObservationQuality ordinal
    val provenanceIsPreliminary: Boolean,
    val provenanceIsRevised: Boolean,
    val provenanceHasConflictingSources: Boolean,
    val provenanceValidationWarnings: String,  // JSON array
    // License (MANDATORY per LC-9)
    val licenseTag: Int,                // LicenseTag ordinal
    val licenseAttributionText: String?,
    val licenseUrl: String?,
    val licenseCommercialUsePermitted: Boolean,
    val licenseRedistributionPermitted: Boolean,
    val licenseCustomText: String?,
    // Privacy (MANDATORY per LC-9)
    val privacyClass: Int,              // PrivacyClass ordinal
    // Bitemporal timestamps
    val tEvent: Long,                   // When it happened
    val tObserved: Long,                // When AETHER learned it
    val tIngested: Long,                // When normalized and stored
    // Geometry
    val geometryLatitude: Double?,
    val geometryLongitude: Double?,
    val geometryHeight: Double?,
    val polygonVertices: String?,       // JSON
    val polygonHoles: String?,          // JSON
    // Uncertainty (MANDATORY)
    val uncertaintyType: Int,           // Radius=0, Covariance=1
    val uncertaintyRadius: Double?,
    val uncertaintyCovariance: String?, // JSON
    // H3 cells for baselines/proximity (§5.3)
    val h3CellRes5: Long?,
    val h3CellRes7: Long?,
    val h3CellRes9: Long?,
    // Metadata
    val crs: String = "WGS84",
    val units: String = "SI",
    val variableId: String?,
    val payload: ByteArray?,            // Serialized protobuf Any
    val confidence: Int = 100
) {
    companion object {
        private val json = Json { ignoreUnknownKeys = true }

        fun fromProto(obs: Observation): ObservationEntity {
            val prov = obs.provenance
            val lic = obs.license
            return ObservationEntity(
                observationId = obs.observationId,
                sourceId = obs.sourceId,
                providerRecordId = obs.providerRecordId,
                provenanceSourceId = prov.sourceId,
                provenanceProviderId = prov.providerId,
                provenanceDatasetId = prov.datasetId,
                provenanceAdapterVersion = prov.adapterVersion,
                provenanceRetrievalCursor = prov.retrievalCursor,
                provenanceTObserved = prov.tObserved?.seconds?.toLong() ?: 0 * 1000 + (prov.tObserved?.nanos ?: 0) / 1_000_000,
                provenanceTIngested = prov.tIngested?.seconds?.toLong() ?: 0 * 1000 + (prov.tIngested?.nanos ?: 0) / 1_000_000,
                provenanceTPublished = prov.tPublished?.let { it.seconds * 1000 + it.nanos / 1_000_000 },
                provenanceTEvent = prov.tEvent?.let { it.seconds * 1000 + it.nanos / 1_000_000 },
                provenanceTProcessed = prov.tProcessed?.let { it.seconds * 1000 + it.nanos / 1_000_000 },
                provenanceTransformationLineage = prov.transformationLineage,
                provenanceSourceVersion = prov.sourceVersion,
                provenanceQuality = prov.quality?.quality?.ordinal ?: 0,
                provenanceIsPreliminary = prov.quality?.isPreliminary ?: false,
                provenanceIsRevised = prov.quality?.isRevised ?: false,
                provenanceHasConflictingSources = prov.quality?.hasConflictingSources ?: false,
                provenanceValidationWarnings = json.encodeToString(prov.quality?.validationWarnings ?: emptyList()),
                licenseTag = lic.tag.ordinal,
                licenseAttributionText = lic.attributionText,
                licenseUrl = lic.licenseUrl,
                licenseCommercialUsePermitted = lic.commercialUsePermitted,
                licenseRedistributionPermitted = lic.redistributionPermitted,
                licenseCustomText = lic.customLicenseText,
                privacyClass = obs.privacyClass.ordinal,
                tEvent = obs.tEvent?.seconds?.toLong() ?: 0 * 1000 + (obs.tEvent?.nanos ?: 0) / 1_000_000,
                tObserved = obs.tObserved?.seconds?.toLong() ?: 0 * 1000 + (obs.tObserved?.nanos ?: 0) / 1_000_000,
                tIngested = obs.tIngested?.seconds?.toLong() ?: 0 * 1000 + (obs.tIngested?.nanos ?: 0) / 1_000_000,
                geometryLatitude = obs.geometry?.latitude,
                geometryLongitude = obs.geometry?.longitude,
                geometryHeight = obs.geometry?.height,
                polygonVertices = obs.polygon?.vertices?.let { json.encodeToString(it) },
                polygonHoles = obs.polygon?.holes?.let { json.encodeToString(it) },
                uncertaintyType = when (obs.uncertainty) {
                    is org.aether.model.Uncertainty.Radius -> 0
                    is org.aether.model.Uncertainty.Covariance -> 1
                },
                uncertaintyRadius = (obs.uncertainty as? org.aether.model.Uncertainty.Radius)?.meters,
                uncertaintyCovariance = (obs.uncertainty as? org.aether.model.Uncertainty.Covariance)?.let { json.encodeToString(it) },
                h3CellRes5 = obs.h3Cells.firstOrNull { it.resolution == 5 }?.cellId,
                h3CellRes7 = obs.h3Cells.firstOrNull { it.resolution == 7 }?.cellId,
                h3CellRes9 = obs.h3Cells.firstOrNull { it.resolution == 9 }?.cellId,
                crs = obs.crs,
                units = obs.units,
                variableId = obs.variableId,
                payload = obs.payload?.toByteArray(),
                confidence = obs.confidence
            )
        }
    }
}

/**
 * Room entity for Entity (§5.1)
 */
@Entity(
    tableName = "entities",
    indices = [
        Index(value = ["kind"]),
        Index(value = ["privacy_class"]),
        Index(value = ["ttl"])
    ]
)
data class EntityEntity(
    @PrimaryKey val entityId: String = UUID.randomUUID().toString(),
    val kind: Int,                      // EntityKind ordinal
    // Keys (oneof)
    val icao24: String?,
    val mmsi: String?,
    val noradId: Long?,
    val localTrackId: String?,
    val zoneId: String?,
    val privacyClass: Int,              // PrivacyClass ordinal
    val currentState: ByteArray?,       // Serialized ObservationState protobuf
    val ttl: Long,                      // Timestamp milliseconds
    val confidence: Double,
    val sourceIds: String,              // JSON array
    val metadata: String                // JSON map
) {
    companion object {
        private val json = Json { ignoreUnknownKeys = true }

        fun fromProto(entity: Entity): EntityEntity {
            val keys = entity.keys
            return EntityEntity(
                entityId = entity.entityId,
                kind = entity.kind.ordinal,
                icao24 = keys.icao24,
                mmsi = keys.mmsi,
                noradId = keys.noradId,
                localTrackId = keys.localTrackId,
                zoneId = keys.zoneId,
                privacyClass = entity.privacyClass.ordinal,
                currentState = entity.currentState?.toByteArray(),
                ttl = entity.ttl?.seconds?.toLong() ?: 0 * 1000 + (entity.ttl?.nanos ?: 0) / 1_000_000,
                confidence = entity.confidence,
                sourceIds = json.encodeToString(entity.sourceIds),
                metadata = json.encodeToString(entity.metadata)
            )
        }
    }
}

/**
 * Room entity for Track points (§5.1) - 72h ring buffer
 */
@Entity(
    tableName = "track_points",
    indices = [
        Index(value = ["track_id", "timestamp"]),
        Index(value = ["timestamp"])  // For compaction/cleanup
    ]
)
data class TrackPointEntity(
    @PrimaryKey(autoGenerate = true) val id: Long = 0,
    val trackId: String,
    val entityId: String,
    val timestamp: Long,                // Milliseconds since epoch
    val latitude: Double,
    val longitude: Double,
    val height: Double,
    val velocityLatitude: Double?,
    val velocityLongitude: Double?,
    val velocityHeight: Double?,
    val uncertaintyType: Int,
    val uncertaintyRadius: Double?,
    val uncertaintyCovariance: String?,
    val observationIds: String,         // JSON array
    val confidence: Double,
    val attributes: String              // JSON map
)

/**
 * Room entity for Zone (§5.4)
 */
@Entity(tableName = "zones")
data class ZoneEntity(
    @PrimaryKey val zoneId: String = UUID.randomUUID().toString(),
    val name: String,
    val polygonVertices: String,        // JSON
    val polygonHoles: String,           // JSON
    val h3CoverRes7: String,            // JSON array of H3 cells
    val h3CoverRes9: String,            // JSON array of H3 cells
    val subscribedLayers: String,       // JSON array
    val quietHours: String,             // JSON map
    val baselines: String,              // JSON map
    val privacyClass: Int = PrivacyClass.USER_PRIVATE.ordinal
)

/**
 * Room entity for Score (§7.1)
 */
@Entity(
    tableName = "scores",
    indices = [
        Index(value = ["zone_id", "expires"]),
        Index(value = ["tier"])
    ]
)
data class ScoreEntity(
    @PrimaryKey val scoreId: String = UUID.randomUUID().toString(),
    val zoneId: String,
    val tier: Int,                      // ScoreTier ordinal
    val value: Double,
    val evidence: String,               // JSON array of Evidence
    val expires: Long,                  // Timestamp milliseconds
    val modelVersions: String,          // JSON map
    val actions: String                 // JSON array
)

/**
 * Room entity for Event (§5.4)
 */
@Entity(
    tableName = "events",
    indices = [
        Index(value = ["kind", "t_start"]),
        Index(value = ["privacy_class"])
    ]
)
data class EventEntity(
    @PrimaryKey val eventId: String = UUID.randomUUID().toString(),
    val kind: String,
    val latitude: Double?,
    val longitude: Double?,
    val polygonVertices: String?,       // JSON
    val tStart: Long,
    val tEnd: Long?,
    val linkedEntityIds: String,        // JSON array
    val severityHint: Int,
    val privacyClass: Int,
    val sourceIds: String,              // JSON array
    val provenance: ByteArray,          // Serialized Provenance protobuf
    val license: ByteArray              // Serialized LicenseInfo protobuf
)

/**
 * Room entity for Audit Log (§13.5)
 */
@Entity(
    tableName = "audit_log",
    indices = [
        Index(value = ["timestamp"]),
        Index(value = ["event_type"])
    ]
)
data class AuditLogEntity(
    @PrimaryKey(autoGenerate = true) val id: Long = 0,
    val timestamp: Long,                // Milliseconds since epoch
    val eventType: String,              // "detection", "tool_call", "export", "permission_change", "model_update", "rule_update"
    val entityId: String?,              // Related entity (if any)
    val scoreId: String?,               // Related score (if any)
    val evidenceIds: String,            // JSON array
    val userAction: String?,            // "confirm", "dismiss", "mute", "export", "share"
    val details: String,                // JSON
    val hashChain: String               // Hash of previous entry for tamper evidence
)

/**
 * Room entity for Offline Packs (§11.1)
 */
@Entity(tableName = "offline_packs")
data class OfflinePackEntity(
    @PrimaryKey val packId: String = UUID.randomUUID().toString(),
    val name: String,
    val regionH3Cells: String,          // JSON array of H3 cells (resolution 5)
    val baseMapVersion: String,
    val terrainVersion: String,
    val tleVersion: String,
    val baselinesVersion: String,
    val sizeBytes: Long,
    val downloadedAt: Long,
    val expiresAt: Long?,
    val isActive: Boolean = true
)

/**
 * Room entity for Model Registry (§11.1)
 */
@Entity(tableName = "model_registry")
data class ModelRegistryEntity(
    @PrimaryKey val modelId: String = UUID.randomUUID().toString(),
    val name: String,
    val version: String,
    val hash: String,                   // SHA-256
    val tier: String,                   // "A", "B", "C"
    val downloadUrl: String,
    val signature: String,              // Signed manifest
    val installedAt: Long?,
    val isActive: Boolean = false
)