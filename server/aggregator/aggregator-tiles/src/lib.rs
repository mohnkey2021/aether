//! AETHER Aggregator Tiles
//! 
//! Per §12: PMTiles generation, vector/raster tile serving, offline packs

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use h3o::{CellIndex, Resolution};
use pmtiles::{PmtilesArchive, PmtilesWriter, TileData, TileType, Compression};
use sqlx::PgPool;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

use aggregator_core::{Observation, Wgs84Point, H3Index};

// ============================================================================
// Tile Layer Definitions
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TileLayer {
    pub id: String,
    pub name: String,
    pub layer_type: TileLayerType,
    pub min_zoom: u8,
    pub max_zoom: u8,
    pub tile_size: u32,
    pub attribution: String,
    pub source_query: String,  // SQL query for tile data
    pub style: Option<String>, // MapLibre style JSON
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TileLayerType {
    Vector,   // MVT (Protobuf)
    Raster,   // PNG/JPG
    Pmtiles,  // PMTiles archive
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TileLayerConfig {
    pub layers: Vec<TileLayer>,
    pub pmtiles_dir: String,
    pub cache_dir: String,
    pub max_cache_size_gb: u64,
    pub rebuild_interval_hours: u64,
}

// ============================================================================
// PMTiles Generator
// ============================================================================

pub struct PmtilesGenerator {
    pool: PgPool,
    config: TileLayerConfig,
    writer: Arc<Mutex<PmtilesWriter>>,
}

impl PmtilesGenerator {
    pub fn new(pool: PgPool, config: TileLayerConfig) -> Result<Self> {
        let writer = PmtilesWriter::new(&config.pmtiles_dir)?;
        Ok(Self {
            pool,
            config,
            writer: Arc::new(Mutex::new(writer)),
        })
    }
    
    pub async fn rebuild_layer(&self, layer: &TileLayer) -> Result<()> {
        info!("Rebuilding PMTiles for layer: {}", layer.id);
        
        let mut writer = self.writer.lock().await;
        
        // Create archive if needed
        let archive_path = format!("{}/{}.pmtiles", self.config.pmtiles_dir, layer.id);
        let mut archive = PmtilesArchive::create(&archive_path)?;
        
        // Set metadata
        archive.set_metadata(pmtiles::Metadata {
            name: layer.name.clone(),
            description: Some(format!("AETHER {} layer", layer.id)),
            format: Some(TileType::Mvt),
            bounds: Some([-180.0, -85.0511, 180.0, 85.0511]),
            center: Some([0.0, 0.0, 2.0]),
            min_zoom: layer.min_zoom,
            max_zoom: layer.max_zoom,
            vector_layers: Some(vec![pmtiles::VectorLayer {
                id: layer.id.clone(),
                description: Some(layer.name.clone()),
                min_zoom: layer.min_zoom,
                max_zoom: layer.max_zoom,
                fields: HashMap::new(),
            }]),
            ..Default::default()
        })?;
        
        // Generate tiles for each zoom level
        for zoom in layer.min_zoom..=layer.max_zoom {
            let tiles = self.generate_tiles_for_zoom(layer, zoom).await?;
            
            for (tile_id, data) in tiles {
                let (z, x, y) = decode_tile_id(tile_id);
                archive.write_tile(z, x, y, &data, Compression::Gzip)?;
            }
        }
        
        archive.finalize()?;
        info!("Completed PMTiles for layer: {}", layer.id);
        Ok(())
    }
    
    async fn generate_tiles_for_zoom(&self, layer: &TileLayer, zoom: u8) -> Result<HashMap<u64, Bytes>> {
        // Query database for features in this zoom level
        // This is a simplified version - production would use PostGIS ST_AsMVT
        let mut tiles = HashMap::new();
        
        // Example: query observations and convert to MVT
        let rows = sqlx::query(
            "SELECT geometry, properties FROM observations 
             WHERE layer_id = $1 AND zoom_level = $2"
        )
        .bind(&layer.id)
        .bind(zoom as i32)
        .fetch_all(&self.pool)
        .await?;
        
        // Group by tile
        let mut tile_features: HashMap<u64, Vec<Feature>> = HashMap::new();
        
        for row in rows {
            let geom: geo_types::Geometry<f64> = row.get("geometry");
            let props: serde_json::Value = row.get("properties");
            
            // Compute tile coordinates for each feature
            let tiles_for_feature = tiles_for_geometry(&geom, zoom);
            
            for tile_id in tiles_for_feature {
                tile_features.entry(tile_id).or_default().push(Feature {
                    geometry: geom.clone(),
                    properties: props.clone(),
                });
            }
        }
        
        // Encode each tile as MVT
        for (tile_id, features) in tile_features {
            let mvt_data = encode_mvt(&features, zoom)?;
            tiles.insert(tile_id, Bytes::from(mvt_data));
        }
        
        Ok(tiles)
    }
}

fn decode_tile_id(tile_id: u64) -> (u8, u32, u32) {
    let z = (tile_id >> 48) as u8;
    let x = ((tile_id >> 16) & 0xFFFFFFFF) as u32;
    let y = (tile_id & 0xFFFFFFFF) as u32;
    (z, x, y)
}

fn encode_tile_id(z: u8, x: u32, y: u32) -> u64 {
    ((z as u64) << 48) | ((x as u64) << 16) | (y as u64)
}

#[derive(Debug, Clone)]
struct Feature {
    geometry: geo_types::Geometry<f64>,
    properties: serde_json::Value,
}

fn tiles_for_geometry(geom: &geo_types::Geometry<f64>, zoom: u8) -> Vec<u64> {
    // Compute which tiles intersect this geometry
    // Simplified: return tile for centroid
    let centroid = geom.centroid().unwrap_or_else(|| geo_types::Point::new(0.0, 0.0));
    let (x, y) = lonlat_to_tile(centroid.x(), centroid.y(), zoom);
    vec![encode_tile_id(zoom, x, y)]
}

fn lonlat_to_tile(lon: f64, lat: f64, zoom: u8) -> (u32, u32) {
    let n = 2.0_f64.powi(zoom as i32);
    let x = ((lon + 180.0) / 360.0 * n).floor() as u32;
    let lat_rad = lat.to_radians();
    let y = ((1.0 - (lat_rad.tan() + 1.0 / lat_rad.cos()).ln() / std::f64::consts::PI) / 2.0 * n).floor() as u32;
    (x.min(n as u32 - 1), y.min(n as u32 - 1))
}

fn encode_mvt(features: &[Feature], zoom: u8) -> Result<Vec<u8>> {
    // Encode features as Mapbox Vector Tile (protobuf)
    // This would use the mvt crate in production
    Ok(vec![]) // Placeholder
}

// ============================================================================
// Tile Server
// ============================================================================

pub struct TileServer {
    pool: PgPool,
    config: TileLayerConfig,
    cache: Arc<Mutex<lru::LruCache<String, Bytes>>>,
}

impl TileServer {
    pub fn new(pool: PgPool, config: TileLayerConfig) -> Self {
        let cache = lru::LruCache::new(std::num::NonZeroUsize::new(10000).unwrap());
        Self {
            pool,
            config,
            cache: Arc::new(Mutex::new(cache)),
        }
    }
    
    pub async fn get_vector_tile(&self, layer: &str, z: u8, x: u32, y: u32) -> Result<Option<Bytes>> {
        // Check cache first
        let cache_key = format!("{}/{}/{}/{}", layer, z, x, y);
        if let Some(data) = self.cache.lock().await.get(&cache_key) {
            return Ok(Some(data.clone()));
        }
        
        // Query database for MVT
        let data = self.query_mvt(layer, z, x, y).await?;
        
        if let Some(ref d) = data {
            self.cache.lock().await.put(cache_key, d.clone());
        }
        
        Ok(data)
    }
    
    pub async fn get_raster_tile(&self, layer: &str, z: u8, x: u32, y: u32) -> Result<Option<Bytes>> {
        // Raster tile generation (PNG)
        Ok(None)
    }
    
    pub async fn get_pmtiles(&self, layer: &str) -> Result<Option<Bytes>> {
        // Serve PMTiles archive
        let path = format!("{}/{}.pmtiles", self.config.pmtiles_dir, layer);
        let data = tokio::fs::read(&path).await.ok();
        data.map(Bytes::from)
    }
    
    async fn query_mvt(&self, layer: &str, z: u8, x: u32, y: u32) -> Result<Option<Bytes>> {
        // Compute tile bounds
        let bounds = tile_bounds(z, x, y);
        
        // Query PostGIS for features in tile bounds
        // ST_AsMVT would be used in production
        Ok(None)
    }
}

fn tile_bounds(z: u8, x: u32, y: u32) -> (f64, f64, f64, f64) {
    let n = 2.0_f64.powi(z as i32);
    let lon_min = x as f64 / n * 360.0 - 180.0;
    let lon_max = (x + 1) as f64 / n * 360.0 - 180.0;
    
    let lat_rad_max = std::f64::consts::PI - 2.0 * std::f64::consts::PI * y as f64 / n;
    let lat_rad_min = std::f64::consts::PI - 2.0 * std::f64::consts::PI * (y + 1) as f64 / n;
    
    let lat_max = lat_rad_max.tan().atan() * 180.0 / std::f64::consts::PI;
    let lat_min = lat_rad_min.tan().atan() * 180.0 / std::f64::consts::PI;
    
    (lon_min, lat_min, lon_max, lat_max)
}

// ============================================================================
// Offline Pack Generator
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OfflinePack {
    pub id: String,
    pub name: String,
    pub region: Region,
    pub layers: Vec<String>,
    pub min_zoom: u8,
    pub max_zoom: u8,
    pub include_terrain: bool,
    pub include_tles: bool,
    pub include_baselines: bool,
    pub created_at: DateTime<Utc>,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Region {
    pub h3_cells: Vec<H3Index>,
    pub bbox: Option<BBox>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BBox {
    pub min_lat: f64,
    pub min_lon: f64,
    pub max_lat: f64,
    pub max_lon: f64,
}

pub struct OfflinePackGenerator {
    pool: PgPool,
    tile_server: Arc<TileServer>,
    config: TileLayerConfig,
}

impl OfflinePackGenerator {
    pub fn new(pool: PgPool, tile_server: Arc<TileServer>, config: TileLayerConfig) -> Self {
        Self { pool, tile_server, config }
    }
    
    pub async fn generate_pack(&self, pack: &OfflinePack) -> Result<Vec<u8>> {
        // Create a zip/archive with:
        // 1. PMTiles for each layer in region
        // 2. Terrain tiles (if requested)
        // 3. TLE file (if requested)
        // 4. Baselines JSON (if requested)
        // 5. Manifest.json
        
        let mut archive = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        
        // Add PMTiles for each layer
        for layer_id in &pack.layers {
            if let Some(layer) = self.config.layers.iter().find(|l| l.id == *layer_id) {
                // Extract region from PMTiles
                let pmtiles_data = self.extract_region_pmtiles(layer, &pack.region).await?;
                archive.start_file(format!("tiles/{}.pmtiles", layer_id), zip::write::FileOptions::default())?;
                archive.write_all(&pmtiles_data)?;
            }
        }
        
        // Add TLE file
        if pack.include_tles {
            let tle_data = self.get_current_tles().await?;
            archive.start_file("satellites/tle.json", zip::write::FileOptions::default())?;
            archive.write_all(&serde_json::to_vec(&tle_data)?)?;
        }
        
        // Add baselines
        if pack.include_baselines {
            let baselines = self.get_baselines(&pack.region).await?;
            archive.start_file("baselines.json", zip::write::FileOptions::default())?;
            archive.write_all(&serde_json::to_vec(&baselines)?)?;
        }
        
        // Add manifest
        let manifest = PackManifest {
            pack: pack.clone(),
            layers: pack.layers.clone(),
            tile_scheme: "xyz".to_string(),
            format_version: 1,
        };
        archive.start_file("manifest.json", zip::write::FileOptions::default())?;
        archive.write_all(&serde_json::to_vec(&manifest)?)?;
        
        archive.finish()?;
        let data = archive.into_inner().into_inner();
        Ok(data)
    }
    
    async fn extract_region_pmtiles(&self, layer: &TileLayer, region: &Region) -> Result<Vec<u8>> {
        // Extract tiles for region from PMTiles
        // This would use pmtiles crate to read and filter
        Ok(vec![])
    }
    
    async fn get_current_tles(&self) -> Result<Vec<TleEntry>> {
        // Fetch current TLEs from database
        Ok(vec![])
    }
    
    async fn get_baselines(&self, region: &Region) -> Result<HashMap<String, BaselineData>> {
        // Fetch baselines for region
        Ok(HashMap::new())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TleEntry {
    norad_id: i64,
    name: String,
    line1: String,
    line2: String,
    epoch: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BaselineData {
    layer: String,
    h3_cell: u64,
    hour_of_week: u8,
    median: f64,
    mad: f64,
    ewma: f64,
    sample_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PackManifest {
    pack: OfflinePack,
    layers: Vec<String>,
    tile_scheme: String,
    format_version: u32,
}