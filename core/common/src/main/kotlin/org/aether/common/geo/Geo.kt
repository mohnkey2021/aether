package org.aether.common.geo

import com.uber.h3core.H3Core
import com.uber.h3core.util.GeoCoord
import kotlinx.serialization.Serializable
import java.util.Locale

/**
 * H3 geospatial indexing per §5.3
 * Resolutions used:
 * - Resolution 5: ~1.2km cells, for regional baselines and convergence
 * - Resolution 7: ~460m cells, for Watch Zone cover and proximity
 * - Resolution 9: ~170m cells, for fine-grained baselines and camera correlation
 */
object H3 {
    private val instance = H3Core.newInstance()

    // Resolution constants
    const val RESOLUTION_REGIONAL = 5   // ~1.2km
    const val RESOLUTION_ZONE = 7       // ~460m
    const val RESOLUTION_FINE = 9       // ~170m
    const val RESOLUTION_COARSE = 3     // ~12km (for global overview)

    val ALL_RESOLUTIONS = listOf(RESOLUTION_COARSE, RESOLUTION_REGIONAL, RESOLUTION_ZONE, RESOLUTION_FINE)

    fun latLonToCell(lat: Double, lon: Double, resolution: Int): Long {
        return instance.latLonToCell(lat, lon, resolution)
    }

    fun cellToLatLon(cell: Long): GeoCoord {
        return instance.cellToLatLon(cell)
    }

    fun cellToBoundary(cell: Long): List<GeoCoord> {
        return instance.cellToBoundary(cell)
    }

    fun kRing(origin: Long, k: Int): List<Long> {
        return instance.kRing(origin, k)
    }

    fun gridDisk(origin: Long, k: Int): List<Long> {
        return instance.gridDisk(origin, k)
    }

    fun cellsToPolygon(cells: List<Long>): List<List<GeoCoord>> {
        return instance.cellsToPolygon(cells)
    }

    fun polygonToCells(polygon: List<GeoCoord>, resolution: Int): List<Long> {
        return instance.polygonToCells(polygon, resolution)
    }

    fun polygonToCells(geojson: String, resolution: Int): List<Long> {
        // Parse GeoJSON and convert
        return polygonToCells(parseGeoJsonPolygon(geojson), resolution)
    }

    private fun parseGeoJsonPolygon(geojson: String): List<GeoCoord> {
        // Simplified - in production use a proper GeoJSON parser
        return emptyList()
    }

    fun getResolution(cell: Long): Int = instance.getResolution(cell)
    fun getBaseCell(cell: Long): Int = instance.getBaseCell(cell)
    fun isValidCell(cell: Long): Boolean = instance.isValidCell(cell)

    fun cellToParent(cell: Long, parentRes: Int): Long = instance.cellToParent(cell, parentRes)
    fun cellToChildren(cell: Long, childRes: Int): List<Long> = instance.cellToChildren(cell, childRes)

    fun distance(origin: Long, target: Long): Int = instance.distance(origin, target)

    fun cellToString(cell: Long): String = instance.cellToString(cell)
    fun stringToCell(str: String): Long = instance.stringToCell(str)

    fun cellAreaM2(cell: Long): Double = instance.cellArea(cell, com.uber.h3core.Unit.M)
    fun cellAreaKm2(cell: Long): Double = instance.cellArea(cell, com.uber.h3core.Unit.KM)

    fun edgeLengthM(cell: Long): Double = instance.edgeLength(cell, com.uber.h3core.Unit.M)
    fun edgeLengthKm(cell: Long): Double = instance.edgeLength(cell, com.uber.h3core.Unit.KM)

    // Convert H3 cell to compact string for storage/UI
    fun cellToHex(cell: Long): String = String.format(Locale.US, "%016x", cell)
    fun hexToCell(hex: String): Long = Long.parseUnsignedLong(hex, 16)

    // Cover a polygon with H3 cells at multiple resolutions
    fun coverPolygonMultiRes(polygon: List<GeoCoord>): Map<Int, List<Long>> {
        return ALL_RESOLUTIONS.associateWith { res -> polygonToCells(polygon, res) }
    }
}

/**
 * WGS84 coordinate with ellipsoidal height (§5.3)
 */
@Serializable
data class Wgs84Point(
    val latitude: Double,   // Degrees, -90 to 90
    val longitude: Double,  // Degrees, -180 to 180
    val height: Double = 0.0  // Ellipsoidal height, meters
) {
    fun toGeoCoord(): GeoCoord = GeoCoord(latitude, longitude)
    fun toH3Cell(resolution: Int): Long = H3.latLonToCell(latitude, longitude, resolution)
    fun toH3Cells(): Map<Int, Long> = H3.ALL_RESOLUTIONS.associateWith { toH3Cell(it) }

    fun distanceTo(other: Wgs84Point): Double {
        // Haversine formula
        val R = 6371000.0 // Earth radius in meters
        val lat1 = Math.toRadians(latitude)
        val lat2 = Math.toRadians(other.latitude)
        val dLat = Math.toRadians(other.latitude - latitude)
        val dLon = Math.toRadians(other.longitude - longitude)

        val a = Math.sin(dLat / 2) * Math.sin(dLat / 2) +
                Math.cos(lat1) * Math.cos(lat2) *
                Math.sin(dLon / 2) * Math.sin(dLon / 2)
        val c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a))
        return R * c
    }

    fun bearingTo(other: Wgs84Point): Double {
        val lat1 = Math.toRadians(latitude)
        val lat2 = Math.toRadians(other.latitude)
        val dLon = Math.toRadians(other.longitude - longitude)

        val y = Math.sin(dLon) * Math.cos(lat2)
        val x = Math.cos(lat1) * Math.sin(lat2) -
                Math.sin(lat1) * Math.cos(lat2) * Math.cos(dLon)
        return (Math.toDegrees(Math.atan2(y, x)) + 360) % 360
    }
}

/**
 * WGS84 polygon for areal observations
 */
@Serializable
data class Wgs84Polygon(
    val vertices: List<Wgs84Point>,
    val holes: List<List<Wgs84Point>> = emptyList()
) {
    fun toGeoCoords(): List<GeoCoord> = vertices.map { it.toGeoCoord() }
    fun toH3Cells(resolution: Int): List<Long> = H3.polygonToCells(toGeoCoords(), resolution)
    fun toH3CellsMultiRes(): Map<Int, List<Long>> = H3.coverPolygonMultiRes(toGeoCoords())

    fun contains(point: Wgs84Point): Boolean {
        // Ray casting algorithm
        var inside = false
        var j = vertices.size - 1
        for (i in vertices.indices) {
            val vi = vertices[i]
            val vj = vertices[j]
            if ((vi.latitude > point.latitude) != (vj.latitude > point.latitude) &&
                point.longitude < (vj.longitude - vi.longitude) * (point.latitude - vi.latitude) / (vj.latitude - vi.latitude) + vi.longitude) {
                inside = !inside
            }
            j = i
        }
        // Check holes
        for (hole in holes) {
            var holeInside = false
            var h = hole.size - 1
            for (k in hole.indices) {
                val hk = hole[k]
                val hh = hole[h]
                if ((hk.latitude > point.latitude) != (hh.latitude > point.latitude) &&
                    point.longitude < (hh.longitude - hk.longitude) * (point.latitude - hk.latitude) / (hh.latitude - hk.latitude) + hk.longitude) {
                    holeInside = !holeInside
                }
                h = k
            }
            if (holeInside) return false
        }
        return inside
    }
}

/**
 * Uncertainty representation per §5.3
 */
@Serializable
sealed interface Uncertainty {
    @Serializable
    data class Radius(val meters: Double) : Uncertainty

    @Serializable
    data class Covariance(
        val matrix: List<Double>,  // Row-major 3x3 or 2x2
        val dimension: Int = 3
    ) : Uncertainty

    fun toRadius(): Double = when (this) {
        is Radius -> meters
        is Covariance -> Math.sqrt(matrix[0]) // Approximate from variance
    }
}

/**
 * H3 index wrapper for serialization
 */
@Serializable
data class H3Index(
    val cellId: Long,
    val resolution: Int
) {
    override fun toString(): String = "${H3.cellToHex(cellId)}/$resolution"
    fun toGeoCoord(): GeoCoord = H3.cellToLatLon(cellId)
    fun toWgs84Point(): Wgs84Point = toGeoCoord().let { Wgs84Point(it.lat, it.lon) }
    fun parent(targetResolution: Int): H3Index = copy(cellId = H3.cellToParent(cellId, targetResolution))
    fun children(targetResolution: Int): List<H3Index> = H3.cellToChildren(cellId, targetResolution).map { H3Index(it, targetResolution) }
    fun kRing(k: Int): List<H3Index> = H3.kRing(cellId, k).map { H3Index(it, resolution) }
}