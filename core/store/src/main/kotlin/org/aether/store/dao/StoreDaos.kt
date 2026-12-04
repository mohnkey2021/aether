package org.aether.store.dao

import androidx.room.Dao
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.Query
import androidx.room.Delete
import androidx.room.Update
import androidx.room.Transaction
import kotlinx.coroutines.flow.Flow
import org.aether.store.entity.*

@Dao
interface ObservationDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insertAll(observations: List<ObservationEntity>)

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insert(observation: ObservationEntity)

    @Query("DELETE FROM observations WHERE t_ingested < :cutoffMs")
    suspend fun deleteOlderThan(cutoffMs: Long): Int

    @Query("SELECT * FROM observations WHERE source_id = :sourceId AND t_event BETWEEN :startMs AND :endMs ORDER BY t_event DESC LIMIT :limit")
    fun getBySourceAndTimeRange(sourceId: String, startMs: Long, endMs: Long, limit: Int): Flow<List<ObservationEntity>>

    @Query("SELECT * FROM observations WHERE h3_cell_res5 = :h3Cell ORDER BY t_event DESC LIMIT :limit")
    fun getByH3CellRes5(h3Cell: Long, limit: Int): Flow<List<ObservationEntity>>

    @Query("SELECT * FROM observations WHERE h3_cell_res7 = :h3Cell ORDER BY t_event DESC LIMIT :limit")
    fun getByH3CellRes7(h3Cell: Long, limit: Int): Flow<List<ObservationEntity>>

    @Query("SELECT * FROM observations WHERE h3_cell_res9 = :h3Cell ORDER BY t_event DESC LIMIT :limit")
    fun getByH3CellRes9(h3Cell: Long, limit: Int): Flow<List<ObservationEntity>>

    @Query("SELECT * FROM observations WHERE privacy_class = :privacyClass ORDER BY t_ingested DESC LIMIT :limit")
    fun getByPrivacyClass(privacyClass: Int, limit: Int): Flow<List<ObservationEntity>>

    @Query("SELECT COUNT(*) FROM observations WHERE t_ingested > :sinceMs")
    suspend fun countSince(sinceMs: Long): Int

    @Query("SELECT * FROM observations WHERE observation_id = :id")
    suspend fun getById(id: String): ObservationEntity?

    @Transaction
    @Query("DELETE FROM observations WHERE t_ingested < :cutoffMs AND privacy_class != :privateClass")
    suspend fun compactPublicObservations(cutoffMs: Long, privateClass: Int): Int
}

@Dao
interface EntityDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insertAll(entities: List<EntityEntity>)

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insert(entity: EntityEntity)

    @Query("SELECT * FROM entities WHERE entity_id = :id")
    suspend fun getById(id: String): EntityEntity?

    @Query("SELECT * FROM entities WHERE kind = :kind AND privacy_class != :excludedPrivacy ORDER BY confidence DESC LIMIT :limit")
    fun getByKind(kind: Int, excludedPrivacy: Int, limit: Int): Flow<List<EntityEntity>>

    @Query("SELECT * FROM entities WHERE icao24 = :icao24")
    suspend fun getByIcao24(icao24: String): EntityEntity?

    @Query("SELECT * FROM entities WHERE mmsi = :mmsi")
    suspend fun getByMmsi(mmsi: String): EntityEntity?

    @Query("SELECT * FROM entities WHERE norad_id = :noradId")
    suspend fun getByNoradId(noradId: Long): EntityEntity?

    @Query("SELECT * FROM entities WHERE local_track_id = :trackId")
    suspend fun getByLocalTrackId(trackId: String): EntityEntity?

    @Query("SELECT * FROM entities WHERE ttl < :nowMs")
    fun getExpired(nowMs: Long): Flow<List<EntityEntity>>

    @Query("DELETE FROM entities WHERE ttl < :nowMs")
    suspend fun deleteExpired(nowMs: Long): Int

    @Query("SELECT * FROM entities WHERE zone_id = :zoneId")
    suspend fun getByZoneId(zoneId: String): EntityEntity?

    @Query("UPDATE entities SET confidence = :confidence, current_state = :state, ttl = :ttl WHERE entity_id = :id")
    suspend fun updateState(id: String, confidence: Double, state: ByteArray, ttl: Long): Int
}

@Dao
interface TrackPointDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insertAll(points: List<TrackPointEntity>)

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insert(point: TrackPointEntity)

    @Query("SELECT * FROM track_points WHERE track_id = :trackId ORDER BY timestamp ASC")
    fun getTrack(trackId: String): Flow<List<TrackPointEntity>>

    @Query("SELECT * FROM track_points WHERE track_id = :trackId AND timestamp BETWEEN :startMs AND :endMs ORDER BY timestamp ASC")
    fun getTrackRange(trackId: String, startMs: Long, endMs: Long): Flow<List<TrackPointEntity>>

    @Query("DELETE FROM track_points WHERE timestamp < :cutoffMs")
    suspend fun deleteOlderThan(cutoffMs: Long): Int

    @Query("DELETE FROM track_points WHERE track_id = :trackId")
    suspend fun deleteTrack(trackId: String): Int

    // For 72h ring buffer compaction - keep every Nth point beyond retention
    @Query("""
        DELETE FROM track_points
        WHERE timestamp < :cutoffMs
        AND id NOT IN (
            SELECT id FROM track_points
            WHERE timestamp < :cutoffMs
            ORDER BY timestamp ASC
        )
        LIMIT :keepCount
    """)
    suspend fun compactOldTracks(cutoffMs: Long, keepCount: Int): Int
}

@Dao
interface ZoneDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insert(zone: ZoneEntity)

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insertAll(zones: List<ZoneEntity>)

    @Query("SELECT * FROM zones WHERE zone_id = :id")
    suspend fun getById(id: String): ZoneEntity?

    @Query("SELECT * FROM zones")
    fun getAll(): Flow<List<ZoneEntity>>

    @Query("DELETE FROM zones WHERE zone_id = :id")
    suspend fun delete(id: String): Int

    @Query("UPDATE zones SET baselines = :baselines WHERE zone_id = :id")
    suspend fun updateBaselines(id: String, baselines: String): Int
}

@Dao
interface ScoreDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insert(score: ScoreEntity)

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insertAll(scores: List<ScoreEntity>)

    @Query("SELECT * FROM scores WHERE zone_id = :zoneId AND expires > :nowMs ORDER BY tier DESC, value DESC")
    fun getActiveForZone(zoneId: String, nowMs: Long): Flow<List<ScoreEntity>>

    @Query("SELECT * FROM scores WHERE tier = :tier AND expires > :nowMs ORDER BY value DESC LIMIT :limit")
    fun getByTier(tier: Int, nowMs: Long, limit: Int): Flow<List<ScoreEntity>>

    @Query("DELETE FROM scores WHERE expires < :nowMs")
    suspend fun deleteExpired(nowMs: Long): Int

    @Query("SELECT * FROM scores WHERE score_id = :id")
    suspend fun getById(id: String): ScoreEntity?
}

@Dao
interface EventDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insert(event: EventEntity)

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insertAll(events: List<EventEntity>)

    @Query("SELECT * FROM events WHERE kind = :kind AND t_start BETWEEN :startMs AND :endMs ORDER BY t_start DESC LIMIT :limit")
    fun getByKindAndTimeRange(kind: String, startMs: Long, endMs: Long, limit: Int): Flow<List<EventEntity>>

    @Query("SELECT * FROM events WHERE event_id = :id")
    suspend fun getById(id: String): EventEntity?

    @Query("DELETE FROM events WHERE t_end IS NOT NULL AND t_end < :cutoffMs")
    suspend fun deleteResolvedOlderThan(cutoffMs: Long): Int
}

@Dao
interface AuditLogDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insert(entry: AuditLogEntity)

    @Query("SELECT * FROM audit_log ORDER BY timestamp DESC LIMIT :limit")
    fun getRecent(limit: Int): Flow<List<AuditLogEntity>>

    @Query("SELECT * FROM audit_log WHERE timestamp BETWEEN :startMs AND :endMs ORDER BY timestamp DESC")
    fun getRange(startMs: Long, endMs: Long): Flow<List<AuditLogEntity>>

    @Query("SELECT * FROM audit_log WHERE event_type = :type ORDER BY timestamp DESC LIMIT :limit")
    fun getByType(type: String, limit: Int): Flow<List<AuditLogEntity>>

    @Query("SELECT MAX(id) FROM audit_log")
    suspend fun getLastId(): Long?

    @Query("SELECT hash_chain FROM audit_log WHERE id = :id")
    suspend fun getHashChain(id: Long): String?
}

@Dao
interface OfflinePackDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insert(pack: OfflinePackEntity)

    @Query("SELECT * FROM offline_packs WHERE is_active = 1")
    fun getActive(): Flow<List<OfflinePackEntity>>

    @Query("SELECT * FROM offline_packs WHERE pack_id = :id")
    suspend fun getById(id: String): OfflinePackEntity?

    @Query("UPDATE offline_packs SET is_active = :active WHERE pack_id = :id")
    suspend fun setActive(id: String, active: Boolean): Int

    @Query("DELETE FROM offline_packs WHERE pack_id = :id")
    suspend fun delete(id: String): Int
}

@Dao
interface ModelRegistryDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insert(model: ModelRegistryEntity)

    @Query("SELECT * FROM model_registry WHERE tier = :tier AND is_active = 1")
    suspend fun getActiveForTier(tier: String): ModelRegistryEntity?

    @Query("SELECT * FROM model_registry WHERE model_id = :id")
    suspend fun getById(id: String): ModelRegistryEntity?

    @Query("SELECT * FROM model_registry")
    fun getAll(): Flow<List<ModelRegistryEntity>>

    @Query("UPDATE model_registry SET is_active = :active WHERE model_id = :id")
    suspend fun setActive(id: String, active: Boolean): Int
}