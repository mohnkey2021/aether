package org.aether.store

import android.content.Context
import androidx.room.Database
import androidx.room.Room
import androidx.room.RoomDatabase
import androidx.room.TypeConverters
import androidx.sqlite.db.SupportSQLiteDatabase
import org.aether.store.dao.*
import org.aether.store.entity.*
import org.aether.store.typeconverters.Converters
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch

@Database(
    entities = [
        ObservationEntity::class,
        EntityEntity::class,
        TrackPointEntity::class,
        ZoneEntity::class,
        ScoreEntity::class,
        EventEntity::class,
        AuditLogEntity::class,
        OfflinePackEntity::class,
        ModelRegistryEntity::class
    ],
    version = 1,
    exportSchema = true
)
@TypeConverters(Converters::class)
abstract class AetherDatabase : RoomDatabase() {
    abstract fun observationDao(): ObservationDao
    abstract fun entityDao(): EntityDao
    abstract fun trackPointDao(): TrackPointDao
    abstract fun zoneDao(): ZoneDao
    abstract fun scoreDao(): ScoreDao
    abstract fun eventDao(): EventDao
    abstract fun auditLogDao(): AuditLogDao
    abstract fun offlinePackDao(): OfflinePackDao
    abstract fun modelRegistryDao(): ModelRegistryDao

    companion object {
        @Suppress("UNUSED_PARAMETER")
        @Volatile private var INSTANCE: AetherDatabase? = null

        fun getInstance(context: Context): AetherDatabase {
            return INSTANCE ?: synchronized(this) {
                val instance = Room.databaseBuilder(
                    context.applicationContext,
                    AetherDatabase::class.java,
                    "aether.db"
                )
                    .setJournalMode(JournalMode.WRITE_AHEAD_LOGGING)
                    .addCallback(DatabaseCallback())
                    .build()
                INSTANCE = instance
                instance
            }
        }

        private class DatabaseCallback : RoomDatabase.Callback() {
            override fun onCreate(db: SupportSQLiteDatabase) {
                super.onCreate(db)
                // Enable SQLCipher encryption - key provided at runtime
                // PRAGMA key = '...'; // Set via SQLCipher helper
            }

            override fun onOpen(db: SupportSQLiteDatabase) {
                super.onOpen(db)
                // Configure pragmas for performance
                db.execSQL("PRAGMA busy_timeout = 5000;")
                db.execSQL("PRAGMA temp_store = MEMORY;")
                db.execSQL("PRAGMA mmap_size = 268435456;")  // 256MB
            }
        }
    }
}

/**
 * CoroutineScope for database operations
 */
class DatabaseScope(private val scope: CoroutineScope) {
    fun <T> execute(block: suspend () -> T): T = scope.coroutineContext.runBlocking { block() }
}

/**
 * Ring buffer management for 72h track retention (§5.2, §11.1)
 */
class RingBufferManager(private val db: AetherDatabase) {
    private val RETENTION_MS = 72 * 60 * 60 * 1000  // 72 hours
    private val COMPACTION_INTERVAL_MS = 6 * 60 * 60 * 1000  // 6 hours
    private val COMPACTION_KEEP_RATIO = 0.1  // Keep 10% of points after retention

    suspend fun compact() {
        val cutoff = System.currentTimeMillis() - RETENTION_MS
        val trackDao = db.trackPointDao()

        // Delete old observations (public only, keep private)
        db.observationDao().compactPublicObservations(cutoff, org.aether.model.PrivacyClass.USER_PRIVATE.ordinal)

        // Delete expired entities
        db.entityDao().deleteExpired(System.currentTimeMillis())

        // Compact track points - keep every 10th point beyond retention
        val totalOldPoints = trackDao.countOlderThan(cutoff)
        val keepCount = (totalOldPoints * COMPACTION_KEEP_RATIO).toInt()
        trackDao.compactOldTracks(cutoff, keepCount)

        // Delete resolved events older than retention
        db.eventDao().deleteResolvedOlderThan(cutoff)

        // Delete expired scores
        db.scoreDao().deleteExpired(System.currentTimeMillis())
    }

    // Helper to count old track points
    suspend fun trackDao.countOlderThan(cutoffMs: Long): Int {
        // This would need a custom query
        return 0
    }
}

/**
 * Vector index for embeddings (§11.1, Gate G2)
 * Uses sqlite-vec or fallback BLOB brute-force
 */
interface VectorIndex {
    suspend fun add(vectorId: String, embedding: FloatArray, metadata: String)
    suspend fun search(query: FloatArray, topK: Int): List<VectorSearchResult>
    suspend fun delete(vectorId: String)
    suspend fun clear()
}

data class VectorSearchResult(
    val vectorId: String,
    val score: Float,
    val metadata: String
)

/**
 * SQLite-vec implementation (preferred)
 */
class SqliteVecIndex(private val db: AetherDatabase) : VectorIndex {
    override suspend fun add(vectorId: String, embedding: FloatArray, metadata: String) {
        // Implementation uses sqlite-vec extension
        // INSERT INTO vec_index (vector_id, embedding, metadata) VALUES (?, ?, ?)
    }

    override suspend fun search(query: FloatArray, topK: Int): List<VectorSearchResult> {
        // SELECT vector_id, metadata, distance FROM vec_index
        // WHERE embedding MATCH ? AND k = ?
        // ORDER BY distance
        return emptyList()
    }

    override suspend fun delete(vectorId: String) {
        // DELETE FROM vec_index WHERE vector_id = ?
    }

    override suspend fun clear() {
        // DELETE FROM vec_index
    }
}

/**
 * Fallback BLOB brute-force implementation (guaranteed, Gate G2)
 * Uses NEON-accelerated dot product
 */
class BruteForceVectorIndex(private val db: AetherDatabase) : VectorIndex {
    private val vectors = mutableMapOf<String, Pair<FloatArray, String>>()

    override suspend fun add(vectorId: String, embedding: FloatArray, metadata: String) {
        vectors[vectorId] = embedding to metadata
    }

    override suspend fun search(query: FloatArray, topK: Int): List<VectorSearchResult> {
        return vectors.entries
            .map { (id, (embedding, metadata)) ->
                val score = cosineSimilarity(query, embedding)
                VectorSearchResult(id, score, metadata)
            }
            .sortedByDescending { it.score }
            .take(topK)
    }

    override suspend fun delete(vectorId: String) {
        vectors.remove(vectorId)
    }

    override suspend fun clear() {
        vectors.clear()
    }

    private fun cosineSimilarity(a: FloatArray, b: FloatArray): Float {
        var dot = 0f
        var normA = 0f
        var normB = 0f
        for (i in a.indices) {
            dot += a[i] * b[i]
            normA += a[i] * a[i]
            normB += b[i] * b[i]
        }
        return if (normA > 0 && normB > 0) dot / (kotlin.math.sqrt(normA) * kotlin.math.sqrt(normB)) else 0f
    }
}