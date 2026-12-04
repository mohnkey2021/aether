package org.aether.common.time

import kotlinx.datetime.Instant
import kotlinx.datetime.TimeZone
import kotlinx.datetime.Clock
import kotlinx.datetime.LocalDateTime
import kotlinx.datetime.format.DateTimeFormatter
import kotlinx.datetime.format.DateTimeFormatStyles
import java.time.ZoneOffset

/**
 * Bitemporal time model per §5.2:
 * - t_event: when the event actually occurred
 * - t_observed: when AETHER received the observation
 * - t_ingested: when normalized and stored
 * - t_published: when provider published (if available)
 * - t_processed: when intelligence processing completed
 */
@kotlinx.serialization.Serializable
data class BitemporalTimestamp(
    val tEvent: Instant,           // When it happened
    val tObserved: Instant,        // When AETHER learned it
    val tIngested: Instant,        // When normalized and stored
    val tPublished: Instant? = null,  // When provider published
    val tProcessed: Instant? = null   // When intelligence processing completed
) {
    companion object {
        fun now(clock: Clock = Clock.System): BitemporalTimestamp {
            val now = clock.now()
            return BitemporalTimestamp(
                tEvent = now,
                tObserved = now,
                tIngested = now,
                tPublished = null,
                tProcessed = null
            )
        }

        fun fromEventTime(tEvent: Instant, clock: Clock = Clock.System): BitemporalTimestamp {
            val now = clock.now()
            return BitemporalTimestamp(
                tEvent = tEvent,
                tObserved = now,
                tIngested = now,
                tPublished = null,
                tProcessed = null
            )
        }
    }

    val latencyObserved: Duration get() = tObserved - tEvent
    val latencyIngested: Duration get() = tIngested - tEvent
    val latencyPublished: Duration? get() = tPublished?.minus(tEvent)
    val latencyProcessed: Duration? get() = tProcessed?.minus(tIngested)

    fun withObserved(observed: Instant): BitemporalTimestamp = copy(tObserved = observed)
    fun withIngested(ingested: Instant): BitemporalTimestamp = copy(tIngested = ingested)
    fun withPublished(published: Instant): BitemporalTimestamp = copy(tPublished = published)
    fun withProcessed(processed: Instant): BitemporalTimestamp = copy(tProcessed = processed)

    fun isStale(maxAge: Duration, clock: Clock = Clock.System): Boolean {
        val age = clock.now() - tEvent
        return age > maxAge
    }

    fun formatForDisplay(zone: TimeZone = TimeZone.currentSystemDefault()): String {
        return tEvent.toLocalDateTime(zone).format(DateTimeFormatter.isoDateTime)
    }
}

/**
 * Time range for queries and scrubbing (§5.2, SX-4)
 */
@kotlinx.serialization.Serializable
data class TimeRange(
    val start: Instant,
    val end: Instant
) {
    fun contains(instant: Instant): Boolean = instant >= start && instant <= end
    fun duration(): Duration = end - start
    fun overlaps(other: TimeRange): Boolean = start <= other.end && end >= other.start
    fun intersection(other: TimeRange): TimeRange? {
        val newStart = max(start, other.start)
        val newEnd = min(end, other.end)
        return if (newStart <= newEnd) TimeRange(newStart, newEnd) else null
    }
}

/**
 * Time scrubber state for SX-4 Time Machine
 */
@kotlinx.serialization.Serializable
data class ScrubberState(
    val currentTime: Instant,
    val playbackRate: Double = 1.0,  // 1.0 = real-time, 0 = paused, negative = reverse
    val range: TimeRange,
    val isPlaying: Boolean = false
) {
    fun advance(delta: Duration): ScrubberState {
        val newTime = when {
            playbackRate > 0 -> (currentTime + (delta * playbackRate)).coerceAtMost(range.end)
            playbackRate < 0 -> (currentTime + (delta * playbackRate)).coerceAtLeast(range.start)
            else -> currentTime
        }
        return copy(currentTime = newTime)
    }
}