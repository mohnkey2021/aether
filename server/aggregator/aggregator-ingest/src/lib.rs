//! AETHER Aggregator Ingest
//! 
//! Per §12: One upstream connection per source, fan-out to clients
//! Implements SourceAdapter trait for each source family

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::{Stream, StreamExt};
use h3o::{CellIndex, Resolution};
use tokio::sync::{broadcast, mpsc, Mutex};
use tokio::time::{interval, sleep};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use aggregator_core::{
    Observation, Provenance, LicenseInfo, LicenseTag, PrivacyClass, QualityFlags,
    ObservationQuality, Wgs84Point, Wgs84Polygon, Uncertainty, H3Index,
    SourceAdapter, Scope, PollResult, Page, TimeRange, SourceHealth, HealthState,
    CapabilityManifest, SourceCapability, AuthMode, AdapterRegistry, Normalizer,
};

use crate::config::IngestConfig;

// ============================================================================
// Configuration
// ============================================================================

pub mod config {
    use super::*;
    use std::collections::HashMap;
    
    #[derive(Clone, Debug)]
    pub struct IngestConfig {
        pub adsb: Option<AdsbConfig>,
        pub ais: Option<AisConfig>,
        pub earthquakes: Option<EarthquakeConfig>,
        pub fires: Option<FiresConfig>,
        pub weather: Option<WeatherConfig>,
        pub satellites: Option<SatelliteConfig>,
        pub poll_interval: Duration,
        pub max_retries: u32,
        pub retry_backoff: Duration,
    }
    
    #[derive(Clone, Debug)]
    pub struct AdsbConfig {
        pub url: String,
        pub api_key: Option<String>,
    }
    
    #[derive(Clone, Debug)]
    pub struct AisConfig {
        pub url: String,
        pub api_key: String,
        pub bbox: Option<BBox>,
    }
    
    #[derive(Clone, Debug)]
    pub struct BBox {
        pub min_lat: f64,
        pub min_lon: f64,
        pub max_lat: f64,
        pub max_lon: f64,
    }
    
    #[derive(Clone, Debug)]
    pub struct EarthquakeConfig {
        pub url: String,
        pub min_magnitude: f64,
    }
    
    #[derive(Clone, Debug)]
    pub struct FiresConfig {
        pub map_key: String,
        pub sources: Vec<String>,
        pub area_km2: f64,
    }
    
    #[derive(Clone, Debug)]
    pub struct WeatherConfig {
        pub url: String,
        pub user_agent: String,
    }
    
    #[derive(Clone, Debug)]
    pub struct SatelliteConfig {
        pub groups: Vec<String>,
        pub cache_ttl_hours: u64,
    }
}

// ============================================================================
// ADS-B Adapter (adsb.lol / OpenSky)
// ============================================================================

pub struct AdsbAdapter {
    config: config::AdsbConfig,
    client: reqwest::Client,
    obs_tx: broadcast::Sender<Observation>,
    health_tx: broadcast::Sender<SourceHealth>,
    state: Arc<Mutex<AdapterState>>,
}

struct AdapterState {
    last_success: Option<DateTime<Utc>>,
    last_failure: Option<DateTime<Utc>>,
    consecutive_failures: u32,
    circuit_open: bool,
    last_cursor: Option<String>,
}

impl AdsbAdapter {
    pub fn new(
        config: config::AdsbConfig,
        obs_tx: broadcast::Sender<Observation>,
        health_tx: broadcast::Sender<SourceHealth>,
    ) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .user_agent("AETHER/0.1")
            .build()
            .unwrap();
        
        Self {
            config,
            client,
            obs_tx,
            health_tx,
            state: Arc::new(Mutex::new(AdapterState {
                last_success: None,
                last_failure: None,
                consecutive_failures: 0,
                circuit_open: false,
                last_cursor: None,
            })),
        }
    }
    
    pub async fn run(&self) -> Result<()> {
        let mut interval = interval(self.poll_interval());
        
        loop {
            interval.tick().await;
            
            if self.is_circuit_open().await {
                sleep(Duration::from_secs(60)).await;
                continue;
            }
            
            match self.poll_once().await {
                Ok(result) => {
                    self.on_success(result).await;
                }
                Err(e) => {
                    self.on_error(e).await;
                }
            }
        }
    }
    
    fn poll_interval(&self) -> Duration {
        Duration::from_secs(10)
    }
    
    async fn poll_once(&self) -> Result<PollResult> {
        let url = format!("{}/lat/0/lon/0/dist/20000", self.config.url.trim_end_matches('/'));
        
        let response = self.client.get(&url).send().await?;
        
        if !response.status().is_success() {
            return Err(anyhow::anyhow!("HTTP {}", response.status()));
        }
        
        let data: serde_json::Value = response.json().await?;
        let now = Utc::now();
        let mut observations = Vec::new();
        
        if let Some(aircraft) = data.get("ac").and_then(|v| v.as_array()) {
            for ac in aircraft {
                if let Some(obs) = self.parse_aircraft(ac, now).await {
                    observations.push(obs);
                }
            }
        }
        
        let next_cursor = data.get("now").and_then(|v| v.as_i64()).map(|v| v.to_string());
        
        Ok(PollResult {
            observations,
            next_cursor,
            has_more: true,
            suggested_poll_interval: self.poll_interval(),
        })
    }
    
    async fn parse_aircraft(&self, ac: &serde_json::Value, now: DateTime<Utc>) -> Option<Observation> {
        let hex = ac.get("hex")?.as_str()?;
        let lat = ac.get("lat")?.as_f64()?;
        let lon = ac.get("lon")?.as_f64()?;
        let altitude = ac.get("altitude").and_then(|v| v.as_i64()).unwrap_or(0) as f64 * 0.3048;
        let nic = ac.get("nic").and_then(|v| v.as_u64()).unwrap_or(0);
        
        // Uncertainty from NIC (Navigation Integrity Category)
        let uncertainty_m = 1852.0 / (1u64 << nic.min(10)) as f64;
        
        let geo = Wgs84Point { latitude: lat, longitude: lon, height: altitude };
        let h3_cell = CellIndex::try_from((lat, lon, Resolution::Seven)).ok()?;
        
        let provenance = Provenance {
            source_id: "adsb-lol".to_string(),
            provider_id: "adsb-lol".to_string(),
            dataset_id: "adsb-realtime".to_string(),
            adapter_version: "1.0".to_string(),
            retrieval_cursor: now.timestamp().to_string(),
            quality: QualityFlags {
                quality: ObservationQuality::High,
                is_preliminary: true,
                is_revised: false,
                has_conflicting_sources: false,
                validation_warnings: vec![],
            },
        };
        
        let license = LicenseInfo {
            tag: LicenseTag::FairUse,
            attribution_text: Some("Data from adsb.lol".to_string()),
            license_url: Some("https://adsb.lol".to_string()),
            commercial_use_permitted: false,
            redistribution_permitted: false,
            custom_license_text: None,
        };
        
        Some(Observation {
            observation_id: Uuid::new_v4(),
            source_id: "adsb-lol".to_string(),
            provider_record_id: Some(hex.to_string()),
            provenance,
            license,
            privacy_class: PrivacyClass::PublicSensitive,
            t_event: now,
            t_observed: now,
            t_ingested: now,
            t_published: None,
            t_processed: None,
            geometry: Some(geo),
            polygon: None,
            uncertainty: Uncertainty::Radius { meters: uncertainty_m.max(100.0) },
            h3_cells: vec![H3Index { cell_id: h3_cell, resolution: 7 }],
            crs: "WGS84".to_string(),
            units: "SI".to_string(),
            variable_id: Some("adsb-aircraft".to_string()),
            payload: None,
            confidence: 95,
        })
    }
    
    async fn on_success(&self, result: PollResult) {
        let mut state = self.state.lock().await;
        state.last_success = Some(Utc::now());
        state.consecutive_failures = 0;
        state.circuit_open = false;
        state.last_cursor = result.next_cursor.clone();
        
        // Fan-out to clients
        for obs in result.observations {
            let _ = self.obs_tx.send(obs);
        }
        
        // Update health
        let health = SourceHealth {
            source_id: "adsb-lol".to_string(),
            state: HealthState::Healthy,
            last_success: state.last_success,
            last_failure: state.last_failure,
            failure_reason: None,
            fallback_in_use: None,
            consecutive_failures: 0,
            quota_remaining: None,
            freshness_seconds: Some(0.0),
            circuit_open: false,
        };
        let _ = self.health_tx.send(health);
    }
    
    async fn on_error(&self, error: anyhow::Error) {
        let mut state = self.state.lock().await;
        state.last_failure = Some(Utc::now());
        state.consecutive_failures += 1;
        
        if state.consecutive_failures >= 5 {
            state.circuit_open = true;
        }
        
        let health = SourceHealth {
            source_id: "adsb-lol".to_string(),
            state: if state.circuit_open { HealthState::Unavailable } else { HealthState::Degraded },
            last_success: state.last_success,
            last_failure: state.last_failure,
            failure_reason: Some(error.to_string()),
            fallback_in_use: None,
            consecutive_failures: state.consecutive_failures,
            quota_remaining: None,
            freshness_seconds: None,
            circuit_open: state.circuit_open,
        };
        let _ = self.health_tx.send(health);
        
        error!("ADS-B adapter error: {}", error);
    }
    
    async fn is_circuit_open(&self) -> bool {
        self.state.lock().await.circuit_open
    }
}

#[async_trait]
impl SourceAdapter for AdsbAdapter {
    fn id(&self) -> &str { "adsb-lol" }
    fn provider(&self) -> &str { "adsb-lol" }
    fn license(&self) -> LicenseInfo {
        LicenseInfo {
            tag: LicenseTag::FairUse,
            attribution_text: Some("Data from adsb.lol".to_string()),
            license_url: Some("https://adsb.lol".to_string()),
            commercial_use_permitted: false,
            redistribution_permitted: false,
            custom_license_text: None,
        }
    }
    fn privacy_class(&self) -> PrivacyClass { PrivacyClass::PublicSensitive }
    fn coverage(&self) -> String { "global".to_string() }
    fn capabilities(&self) -> Vec<SourceCapability> { vec![SourceCapability::Poll, SourceCapability::Health] }
    fn auth_mode(&self) -> AuthMode { AuthMode::Anonymous }
    fn freshness_sla(&self) -> Option<Duration> { Some(Duration::from_secs(30)) }
    fn documented_cadence(&self) -> Option<Duration> { Some(Duration::from_secs(10)) }
    
    async fn stream(&self, _scope: Scope) -> Result<Box<dyn Stream<Item = Result<Observation>> + Send + Unpin>> {
        // ADS-B doesn't have native streaming; use polling
        Err(anyhow::anyhow!("Streaming not supported for ADS-B"))
    }
    
    async fn poll(&self, scope: Scope, cursor: Option<String>) -> Result<PollResult> {
        let result = self.poll_once().await?;
        Ok(result)
    }
    
    async fn backfill(&self, range: TimeRange, scope: Scope) -> Result<Page> {
        // ADS-B historical not available via adsb.lol
        Ok(Page { observations: vec![], next_cursor: None, has_more: false, total_estimate: Some(0) })
    }
    
    async fn health(&self) -> Result<SourceHealth> {
        let state = self.state.lock().await;
        Ok(SourceHealth {
            source_id: "adsb-lol".to_string(),
            state: if state.circuit_open { HealthState::Unavailable } else { HealthState::Healthy },
            last_success: state.last_success,
            last_failure: state.last_failure,
            failure_reason: None,
            fallback_in_use: None,
            consecutive_failures: state.consecutive_failures,
            quota_remaining: None,
            freshness_seconds: None,
            circuit_open: state.circuit_open,
        })
    }
    
    async fn discover_capabilities(&self) -> Result<CapabilityManifest> {
        Ok(CapabilityManifest {
            source_id: "adsb-lol".to_string(),
            capabilities: self.capabilities(),
            capability_details: HashMap::new(),
        })
    }
}

// ============================================================================
// AIS Adapter (AISStream)
// ============================================================================

pub struct AisAdapter {
    config: config::AisConfig,
    obs_tx: broadcast::Sender<Observation>,
    health_tx: broadcast::Sender<SourceHealth>,
    state: Arc<Mutex<AdapterState>>,
}

impl AisAdapter {
    pub fn new(
        config: config::AisConfig,
        obs_tx: broadcast::Sender<Observation>,
        health_tx: broadcast::Sender<SourceHealth>,
    ) -> Self {
        Self {
            config,
            obs_tx,
            health_tx,
            state: Arc::new(Mutex::new(AdapterState {
                last_success: None,
                last_failure: None,
                consecutive_failures: 0,
                circuit_open: false,
                last_cursor: None,
            })),
        }
    }
    
    pub async fn run(&self) -> Result<()> {
        loop {
            if self.connect_and_stream().await.is_err() {
                self.on_error(anyhow::anyhow!("WebSocket disconnected")).await;
                sleep(Duration::from_secs(5)).await;
            }
        }
    }
    
    async fn connect_and_stream(&self) -> Result<()> {
        let url = &self.config.url;
        let (ws_stream, _) = tokio_tungstenite::connect_async(url).await?;
        let (mut write, mut read) = ws_stream.split();
        
        // Send subscription
        let subscription = serde_json::json!({
            "api_key": self.config.api_key,
            "bounding_boxes": self.config.bbox.as_ref().map(|b| vec![[
                b.min_lat, b.min_lon, b.max_lat, b.max_lon
            ]]).unwrap_or(vec![[-90.0, -180.0, 90.0, 180.0]]),
            "message_types": ["PositionReport", "ShipStaticData", "VoyageData"]
        });
        
        write.send(tungstenite::Message::Text(subscription.to_string())).await?;
        
        while let Some(msg) = read.next().await {
            match msg {
                Ok(tungstenite::Message::Text(text)) => {
                    if let Ok(obs) = self.parse_message(&text).await {
                        let _ = self.obs_tx.send(obs);
                    }
                }
                Ok(tungstenite::Message::Ping(data)) => {
                    write.send(tungstenite::Message::Pong(data)).await?;
                }
                Ok(tungstenite::Message::Close(_)) => break,
                Err(e) => return Err(e.into()),
                _ => {}
            }
        }
        
        Ok(())
    }
    
    async fn parse_message(&self, text: &str) -> Result<Observation> {
        let msg: serde_json::Value = serde_json::from_str(text)?;
        
        let msg_type = msg.get("message_type").and_then(|v| v.as_str()).unwrap_or("");
        let metadata = msg.get("meta_data").ok_or_else(|| anyhow::anyhow!("No meta"))?;
        let mmsi = metadata.get("mmsi").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let time_str = metadata.get("time_utc").and_then(|v| v.as_str()).unwrap_or("");
        let event_time = DateTime::parse_from_rfc3339(time_str).unwrap_or_else(|_| Utc::now().into());
        
        let now = Utc::now();
        
        match msg_type {
            "PositionReport" => {
                let pos = msg.get("message").ok_or_else(|| anyhow::anyhow!("No position"))?;
                let lat = pos.get("latitude").and_then(|v| v.as_f64()).unwrap_or(0.0);
                let lon = pos.get("longitude").and_then(|v| v.as_f64()).unwrap_or(0.0);
                let accuracy = pos.get("accuracy").and_then(|v| v.as_bool()).unwrap_or(false);
                
                let geo = Wgs84Point { latitude: lat, longitude: lon, height: 0.0 };
                let h3_cell = CellIndex::try_from((lat, lon, Resolution::Seven)).ok()?;
                
                let provenance = Provenance {
                    source_id: "aisstream".to_string(),
                    provider_id: "aisstream".to_string(),
                    dataset_id: "ais-realtime".to_string(),
                    adapter_version: "1.0".to_string(),
                    retrieval_cursor: event_time.timestamp().to_string(),
                    quality: QualityFlags {
                        quality: ObservationQuality::High,
                        is_preliminary: false,
                        is_revised: false,
                        has_conflicting_sources: false,
                        validation_warnings: vec![],
                    },
                };
                
                let license = LicenseInfo {
                    tag: LicenseTag::FairUse,
                    attribution_text: Some("AIS data from AISStream".to_string()),
                    license_url: Some("https://aisstream.io".to_string()),
                    commercial_use_permitted: false,
                    redistribution_permitted: false,
                    custom_license_text: None,
                };
                
                Ok(Observation {
                    observation_id: Uuid::new_v4(),
                    source_id: "aisstream".to_string(),
                    provider_record_id: Some(mmsi.clone()),
                    provenance,
                    license,
                    privacy_class: PrivacyClass::PublicSensitive,
                    t_event: event_time.with_timezone(&Utc),
                    t_observed: now,
                    t_ingested: now,
                    t_published: None,
                    t_processed: None,
                    geometry: Some(geo),
                    polygon: None,
                    uncertainty: Uncertainty::Radius { meters: if accuracy { 10.0 } else { 100.0 } },
                    h3_cells: vec![H3Index { cell_id: h3_cell, resolution: 7 }],
                    crs: "WGS84".to_string(),
                    units: "SI".to_string(),
                    variable_id: Some("ais-position".to_string()),
                    payload: None,
                    confidence: 90,
                })
            }
            _ => Err(anyhow::anyhow!("Unsupported message type: {}", msg_type)),
        }
    }
    
    async fn on_error(&self, error: anyhow::Error) {
        let mut state = self.state.lock().await;
        state.last_failure = Some(Utc::now());
        state.consecutive_failures += 1;
        if state.consecutive_failures >= 5 {
            state.circuit_open = true;
        }
        error!("AIS adapter error: {}", error);
    }
}

#[async_trait]
impl SourceAdapter for AisAdapter {
    fn id(&self) -> &str { "aisstream" }
    fn provider(&self) -> &str { "aisstream" }
    fn license(&self) -> LicenseInfo {
        LicenseInfo {
            tag: LicenseTag::FairUse,
            attribution_text: Some("AIS data from AISStream".to_string()),
            license_url: Some("https://aisstream.io".to_string()),
            commercial_use_permitted: false,
            redistribution_permitted: false,
            custom_license_text: None,
        }
    }
    fn privacy_class(&self) -> PrivacyClass { PrivacyClass::PublicSensitive }
    fn coverage(&self) -> String { "global".to_string() }
    fn capabilities(&self) -> Vec<SourceCapability> { vec![SourceCapability::Stream, SourceCapability::Health] }
    fn auth_mode(&self) -> AuthMode { AuthMode::ApiKey }
    fn freshness_sla(&self) -> Option<Duration> { Some(Duration::from_secs(60)) }
    fn documented_cadence(&self) -> Option<Duration> { Some(Duration::from_secs(10)) }
    
    async fn stream(&self, _scope: Scope) -> Result<Box<dyn Stream<Item = Result<Observation>> + Send + Unpin>> {
        // Streaming handled by run()
        Err(anyhow::anyhow!("Use run() for streaming"))
    }
    
    async fn poll(&self, _scope: Scope, _cursor: Option<String>) -> Result<PollResult> {
        Ok(PollResult { observations: vec![], next_cursor: None, has_more: false, suggested_poll_interval: Duration::from_secs(10) })
    }
    
    async fn backfill(&self, _range: TimeRange, _scope: Scope) -> Result<Page> {
        Ok(Page { observations: vec![], next_cursor: None, has_more: false, total_estimate: Some(0) })
    }
    
    async fn health(&self) -> Result<SourceHealth> {
        let state = self.state.lock().await;
        Ok(SourceHealth {
            source_id: "aisstream".to_string(),
            state: if state.circuit_open { HealthState::Unavailable } else { HealthState::Healthy },
            last_success: state.last_success,
            last_failure: state.last_failure,
            failure_reason: None,
            fallback_in_use: None,
            consecutive_failures: state.consecutive_failures,
            quota_remaining: None,
            freshness_seconds: None,
            circuit_open: state.circuit_open,
        })
    }
    
    async fn discover_capabilities(&self) -> Result<CapabilityManifest> {
        Ok(CapabilityManifest {
            source_id: "aisstream".to_string(),
            capabilities: self.capabilities(),
            capability_details: HashMap::new(),
        })
    }
}

// ============================================================================
// Ingest Manager
// ============================================================================

pub struct IngestManager {
    adapters: Vec<Box<dyn SourceAdapter>>,
    obs_tx: broadcast::Sender<Observation>,
    health_tx: broadcast::Sender<SourceHealth>,
}

impl IngestManager {
    pub fn new(config: config::IngestConfig) -> Result<Self> {
        let (obs_tx, _) = broadcast::channel(10000);
        let (health_tx, _) = broadcast::channel(1000);
        let mut adapters: Vec<Box<dyn SourceAdapter>> = Vec::new();
        
        // ADS-B
        if let Some(cfg) = config.adsb {
            let adapter = AdsbAdapter::new(cfg, obs_tx.clone(), health_tx.clone());
            adapters.push(Box::new(adapter));
        }
        
        // AIS
        if let Some(cfg) = config.ais {
            let adapter = AisAdapter::new(cfg, obs_tx.clone(), health_tx.clone());
            adapters.push(Box::new(adapter));
        }
        
        // Earthquakes, Fires, Weather, Satellites would be added similarly
        
        Ok(Self {
            adapters,
            obs_tx,
            health_tx,
        })
    }
    
    pub async fn start_all(&self) {
        for adapter in &self.adapters {
            let adapter = adapter.clone();
            tokio::spawn(async move {
                // In production, call adapter.run() or start polling loop
            });
        }
    }
    
    pub fn observations_rx(&self) -> broadcast::Receiver<Observation> {
        self.obs_tx.subscribe()
    }
    
    pub fn health_rx(&self) -> broadcast::Receiver<SourceHealth> {
        self.health_tx.subscribe()
    }
}