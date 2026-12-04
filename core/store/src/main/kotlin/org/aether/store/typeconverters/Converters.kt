package org.aether.store.typeconverters

import androidx.room.TypeConverter
import kotlinx.datetime.Instant
import kotlinx.datetime.TimeZone
import kotlinx.serialization.json.Json
import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import org.aether.common.geo.Wgs84Point
import org.aether.common.geo.Wgs84Polygon
import org.aether.common.geo.H3Index
import org.aether.common.geo.Uncertainty
import org.aether.model.Timestamp
import org.aether.model.PrivacyClass
import org.aether.model.LicenseTag
import org.aether.model.EntityKind
import org.aether.model.ScoreTier
import org.aether.model.ObservationQuality
import org.aether.model.AuthMode
import org.aether.model.SourceCapability

class Converters {
    private val json = Json { ignoreUnknownKeys = true }

    @TypeConverter
    fun instantToLong(instant: Instant?): Long? = instant?.epochMilliseconds

    @TypeConverter
    fun longToInstant(ms: Long?): Instant? = ms?.let { Instant.fromEpochMilliseconds(it) }

    @TypeConverter
    fun timeZoneToString(zone: TimeZone?): String? = zone?.id

    @TypeConverter
    fun stringToTimeZone(id: String?): TimeZone? = id?.let { TimeZone.of(it) }

    @TypeConverter
    fun wgs84PointToJson(point: Wgs84Point?): String? = point?.let { json.encodeToString(it) }

    @TypeConverter
    fun jsonToWgs84Point(jsonStr: String?): Wgs84Point? = jsonStr?.let { json.decodeFromString(it) }

    @TypeConverter
    fun wgs84PolygonToJson(polygon: Wgs84Polygon?): String? = polygon?.let { json.encodeToString(it) }

    @TypeConverter
    fun jsonToWgs84Polygon(jsonStr: String?): Wgs84Polygon? = jsonStr?.let { json.decodeFromString(it) }

    @TypeConverter
    fun h3IndexToJson(index: H3Index?): String? = index?.let { json.encodeToString(it) }

    @TypeConverter
    fun jsonToH3Index(jsonStr: String?): H3Index? = jsonStr?.let { json.decodeFromString(it) }

    @TypeConverter
    fun h3IndexListToJson(list: List<H3Index>?): String? = list?.let { json.encodeToString(it) }

    @TypeConverter
    fun jsonToH3IndexList(jsonStr: String?): List<H3Index>? = jsonStr?.let { json.decodeFromString(it) }

    @TypeConverter
    fun uncertaintyToJson(uncertainty: Uncertainty?): String? = uncertainty?.let { json.encodeToString(it) }

    @TypeConverter
    fun jsonToUncertainty(jsonStr: String?): Uncertainty? = jsonStr?.let { json.decodeFromString(it) }

    @TypeConverter
    fun timestampToLong(ts: Timestamp?): Long? = ts?.let { it.seconds * 1000 + it.nanos / 1_000_000 }

    @TypeConverter
    fun longToTimestamp(ms: Long?): Timestamp? = ms?.let {
        Timestamp.newBuilder()
            .setSeconds(ms / 1000)
            .setNanos((ms % 1000) * 1_000_000)
            .build()
    }

    // Enum converters
    @TypeConverter
    fun privacyClassToInt(p: PrivacyClass): Int = p.ordinal

    @TypeConverter
    fun intToPrivacyClass(i: Int): PrivacyClass = PrivacyClass.forNumber(i) ?: PrivacyClass.PRIVACY_CLASS_UNSPECIFIED

    @TypeConverter
    fun licenseTagToInt(l: LicenseTag): Int = l.ordinal

    @TypeConverter
    fun intToLicenseTag(i: Int): LicenseTag = LicenseTag.forNumber(i) ?: LicenseTag.LICENSE_TAG_UNSPECIFIED

    @TypeConverter
    fun entityKindToInt(e: EntityKind): Int = e.ordinal

    @TypeConverter
    fun intToEntityKind(i: Int): EntityKind = EntityKind.forNumber(i) ?: EntityKind.ENTITY_KIND_UNSPECIFIED

    @TypeConverter
    fun scoreTierToInt(s: ScoreTier): Int = s.ordinal

    @TypeConverter
    fun intToScoreTier(i: Int): ScoreTier = ScoreTier.forNumber(i) ?: ScoreTier.SCORE_TIER_UNSPECIFIED

    @TypeConverter
    fun observationQualityToInt(q: ObservationQuality): Int = q.ordinal

    @TypeConverter
    fun intToObservationQuality(i: Int): ObservationQuality = ObservationQuality.forNumber(i) ?: ObservationQuality.OBSERVATION_QUALITY_UNSPECIFIED

    @TypeConverter
    fun authModeToInt(a: AuthMode): Int = a.ordinal

    @TypeConverter
    fun intToAuthMode(i: Int): AuthMode = AuthMode.forNumber(i) ?: AuthMode.AUTH_MODE_UNSPECIFIED

    @TypeConverter
    fun sourceCapabilityToInt(s: SourceCapability): Int = s.ordinal

    @TypeConverter
    fun intToSourceCapability(i: Int): SourceCapability = SourceCapability.forNumber(i) ?: SourceCapability.SOURCE_CAPABILITY_UNSPECIFIED

    @TypeConverter
    fun sourceCapabilityListToJson(list: List<SourceCapability>?): String? = list?.let { json.encodeToString(it) }

    @TypeConverter
    fun jsonToSourceCapabilityList(jsonStr: String?): List<SourceCapability>? = jsonStr?.let { json.decodeFromString(it) }
}