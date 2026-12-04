//! AETHER Aggregator Core
//! 
//! Per §12: Single upstream connection per source, fan-out to clients,
//! normalization, provenance, license tags, shared signal derivation.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use h3o::{CellIndex, Resolution};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// ============================================================================
// Core Types (mirroring Protobuf schema from core:model)
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Observation {
    pub observation_id: Uuid,
    pub source_id: String,
    pub provider_record_id: Option<String>,
    pub provenance: Provenance,
    pub license: LicenseInfo,
    pub privacy_class: PrivacyClass,
    pub t_event: DateTime<Utc>,
    pub t_observed: DateTime<Utc>,
    pub t_ingested: DateTime<Utc>,
    pub t_published: Option<DateTime<Utc>>,
    pub t_processed: Option<DateTime<Utc>>,
    pub geometry: Option<Wgs84Point>,
    pub polygon: Option<Wgs84Polygon>,
    pub uncertainty: Uncertainty,
    pub h3_cells: Vec<H3Index>,
    pub crs: String,
    pub units: String,
    pub variable_id: Option<String>,
    pub payload: Option<Vec<u8>>,  // Serialized protobuf Any
    pub confidence: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Provenance {
    pub source_id: String,
    pub provider_id: String,
    pub dataset_id: String,
    pub adapter_version: String,
    pub retrieval_cursor: Option<String>,
    pub quality: QualityFlags,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityFlags {
    pub quality: ObservationQuality,
    pub is_preliminary: bool,
    pub is_revised: bool,
    pub has_conflicting_sources: bool,
    pub validation_warnings: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationQuality {
    High,
    Medium,
    Low,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LicenseInfo {
    pub tag: LicenseTag,
    pub attribution_text: Option<String>,
    pub license_url: Option<String>,
    pub commercial_use_permitted: bool,
    pub redistribution_permitted: bool,
    pub custom_license_text: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LicenseTag {
    Apache20,
    Mit,
    Bsd3Clause,
    Odbl,
    CcBy40,
    CcBySa40,
    PublicDomain,
    FairUse,
    ProprietaryRestricted,
    Custom,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrivacyClass {
    Public,
    PublicSensitive,
    UserPrivate,
    PersonEphemeral,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Wgs84Point {
    pub latitude: f64,
    pub longitude: f64,
    pub height: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Wgs84Polygon {
    pub vertices: Vec<Wgs84Point>,
    pub holes: Vec<Vec<Wgs84Point>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Uncertainty {
    Radius { meters: f64 },
    Covariance { matrix: Vec<f64>, dimension: u32 },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct H3Index {
    pub cell_id: u64,
    pub resolution: u8,
}

// ============================================================================
// Source Adapter Contract (§5.5, §21)
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceRegistryEntry {
    pub source_id: String,
    pub provider_name: String,
    pub product_id: String,
    pub adapter_version: String,
    pub documentation_url: String,
    pub protocol: String,
    pub base_url: String,
    pub supported_query_shapes: Vec<String>,
    pub auth_mode: AuthMode,
    pub credential_owner: String,
    pub quota_policy: String,
    pub geographic_extent: String,
    pub spatial_resolution: String,
    pub temporal_range: String,
    pub supported_variables: Vec<String>,
    pub known_gaps: String,
    pub documented_cadence: Duration,
    pub expected_latency: Duration,
    pub freshness_sla: Option<Duration>,
    pub retention: String,
    pub backfill_available: bool,
    pub license: LicenseInfo,
    pub privacy_class: PrivacyClass,
    pub retention_policy: String,
    pub g8_signoff: Option<String>,
    pub health_endpoint: Option<String>,
    pub fallback_source_id: Option<String>,
    pub capabilities: Vec<SourceCapability>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthMode {
    Anonymous,
    ApiKey,
    OAuth,
    LocalAuth,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceCapability {
    Stream,
    Poll,
    Backfill,
    Health,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceHealth {
    pub source_id: String,
    pub state: HealthState,
    pub last_success: Option<DateTime<Utc>>,
    pub last_failure: Option<DateTime<Utc>>,
    pub failure_reason: Option<String>,
    pub fallback_in_use: Option<String>,
    pub consecutive_failures: u32,
    pub quota_remaining: Option<u64>,
    pub freshness_seconds: Option<f64>,
    pub circuit_open: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthState {
    Healthy,
    Degraded,
    Stale,
    Unavailable,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityManifest {
    pub source_id: String,
    pub capabilities: Vec<SourceCapability>,
    pub capability_details: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Scope {
    pub h3_cells: Vec<H3Index>,
    pub bounding_polygon: Option<Wgs84Polygon>,
    pub t_start: Option<DateTime<Utc>>,
    pub t_end: Option<DateTime<Utc>>,
    pub layer_ids: Vec<String>,
    pub max_results: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PollResult {
    pub observations: Vec<Observation>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
    pub suggested_poll_interval: Duration,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Page {
    pub observations: Vec<Observation>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
    pub total_estimate: Option<u64>,
}

#[async_trait]
pub trait SourceAdapter: Send + Sync {
    fn id(&self) -> &str;
    fn provider(&self) -> &str;
    fn license(&self) -> LicenseInfo;
    fn privacy_class(&self) -> PrivacyClass;
    fn coverage(&self) -> String;
    fn capabilities(&self) -> Vec<SourceCapability>;
    fn auth_mode(&self) -> AuthMode;
    fn freshness_sla(&self) -> Option<Duration>;
    fn documented_cadence(&self) -> Option<Duration>;

    async fn stream(&self, scope: Scope) -> anyhow::Result<Box<dyn futures::Stream<Item = anyhow::Result<Observation>> + Send + Unpin>>;
    async fn poll(&self, scope: Scope, cursor: Option<String>) -> anyhow::Result<PollResult>;
    async fn backfill(&self, range: (DateTime<Utc>, DateTime<Utc>), scope: Scope) -> anyhow::Result<Page>;
    async fn health(&self) -> anyhow::Result<SourceHealth>;
    async fn discover_capabilities(&self) -> anyhow::Result<CapabilityManifest>;
}

// ============================================================================
// Adapter Registry
// ============================================================================

pub struct AdapterRegistry {
    adapters: dashmap::DashMap<String, Arc<dyn SourceAdapter>>,
}

impl AdapterRegistry {
    pub fn new() -> Self {
        Self {
            adapters: dashmap::DashMap::new(),
        }
    }

    pub fn register(&self, adapter: Arc<dyn SourceAdapter>) {
        self.adapters.insert(adapter.id().to_string(), adapter);
    }

    pub fn get(&self, source_id: &str) -> Option<Arc<dyn SourceAdapter>> {
        self.adapters.get(source_id).map(|v| v.clone())
    }

    pub fn all(&self) -> Vec<Arc<dyn SourceAdapter>> {
        self.adapters.iter().map(|v| v.clone()).collect()
    }

    pub fn enabled_for_release(&self) -> Vec<Arc<dyn SourceAdapter>> {
        self.adapters
            .iter()
            .filter(|v| v.license().tag != LicenseTag::ProprietaryRestricted || v.license().commercial_use_permitted)
            .map(|v| v.clone())
            .collect()
    }
}

// ============================================================================
// Normalization & Deduplication
// ============================================================================

pub struct Normalizer;

impl Normalizer {
    pub fn normalize(obs: Observation) -> anyhow::Result<Observation> {
        // Validate mandatory fields (LC-9)
        if obs.provenance.source_id.is_empty() {
            anyhow::bail!("Missing mandatory provenance.source_id");
        }
        if obs.license.tag == LicenseTag::Custom && obs.license.custom_license_text.is_none() {
            anyhow::bail!("Custom license requires license_text");
        }
        if obs.privacy_class == PrivacyClass::Public && obs.license.tag == LicenseTag::ProprietaryRestricted {
            // Check G8 sign-off
        }
        if obs.h3_cells.is_empty() {
            anyhow::bail!("At least one H3 cell required");
        }
        if obs.uncertainty_radius().is_none() && obs.uncertainty_covariance().is_none() {
            anyhow::bail!("Uncertainty is mandatory");
        }

        // Normalize time to UTC (preserve source timezone)
        // Normalize geometry to WGS84 (preserve original CRS)
        // Preserve original values and units alongside normalized
        
        Ok(obs)
    }
}

impl Observation {
    pub fn uncertainty_radius(&self) -> Option<f64> {
        match &self.uncertainty {
            Uncertainty::Radius { meters } => Some(*meters),
            _ => None,
        }
    }

    pub fn uncertainty_covariance(&self) -> Option<&Vec<f64>> {
        match &self.uncertainty {
            Uncertainty::Covariance { matrix, .. } => Some(matrix),
            _ => None,
        }
    }
}

// ============================================================================
// Shared Signal Derivation (§12.1)
// ============================================================================

pub mod signals {
    use super::*;

    /// GPS Jamming zones from ADS-B position accuracy fields
    pub fn derive_gps_jamming(obs: &[Observation]) -> Vec<GpsJammingZone> {
        // Implementation per §6: derived in-house from ADS-B
        vec![]
    }

    /// AIS gap and rendezvous detection
    pub fn detect_ais_gaps(obs: &[Observation]) -> Vec<AisGap> {
        // Informed by AIS-LLM and MoCo-AIS literature
        vec![]
    }

    /// Population baselines for Priority Engine
    pub fn compute_baselines(obs: &[Observation]) -> HashMap<String, BaselineStats> {
        // Per H3 cell × hour-of-week × layer
        HashMap::new()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GpsJammingZone {
    pub zone_id: Uuid,
    pub h3_cells: Vec<H3Index>,
    pub confidence: f64,
    pub detected_at: DateTime<Utc>,
    pub source_observations: Vec<Uuid>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AisGap {
    pub gap_id: Uuid,
    pub vessel_mmsi: u32,
    pub gap_start: DateTime<Utc>,
    pub gap_end: DateTime<Utc>,
    pub gap_duration_hours: f64,
    pub last_known_position: Wgs84Point,
    pub confidence: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BaselineStats {
    pub count: u64,
    pub median: f64,
    pub mad: f64,
    pub ewma: f64,
    pub ewma_variance: f64,
    pub cusum: f64,
}