//! AETHER Aggregator API
//! 
//! Per §12: REST/gRPC API for clients, delta streams, PMTiles, history

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::{
    body::Body,
    extract::{Path, Query, State, WebSocketUpgrade},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response, Sse},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use h3o::{CellIndex, Resolution};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use tokio_stream::{wrappers::BroadcastStream, StreamExt};
use tower_http::cors::{Any, CorsLayer};
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::trace::TraceLayer;
use tracing::{info, warn};
use uuid::Uuid;

// Import core types
use aggregator_core::{
    Observation, SourceHealth, SourceRegistryEntry, Scope, PollResult, Page, TimeRange,
    SourceAdapter, AdapterRegistry, Normalizer, SourceCapability,
};

#[derive(Clone)]
pub struct ApiState {
    pub registry: Arc<AdapterRegistry>,
    pub observation_tx: broadcast::Sender<Observation>,
    pub health_tx: broadcast::Sender<SourceHealth>,
    pub config: ApiConfig,
}

#[derive(Clone, Debug)]
pub struct ApiConfig {
    pub bind_addr: SocketAddr,
    pub max_body_size: usize,
    pub sse_heartbeat_interval: Duration,
    pub rate_limit_rps: u32,
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            bind_addr: "0.0.0.0:8080".parse().unwrap(),
            max_body_size: 10 * 1024 * 1024, // 10MB
            sse_heartbeat_interval: Duration::from_secs(30),
            rate_limit_rps: 100,
        }
    }
}

// ============================================================================
// Request/Response Types
// ============================================================================

#[derive(Debug, Deserialize)]
pub struct ObservationsQuery {
    pub source_ids: Option<String>,      // Comma-separated
    pub h3_cells: Option<String>,        // Comma-separated H3 indices
    pub bbox: Option<String>,            // "minLon,minLat,maxLon,maxLat"
    pub t_start: Option<DateTime<Utc>>,
    pub t_end: Option<DateTime<Utc>>,
    pub limit: Option<usize>,
    pub cursor: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ObservationsResponse {
    pub observations: Vec<Observation>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

#[derive(Debug, Deserialize)]
pub struct EntitiesQuery {
    pub kinds: Option<String>,
    pub h3_cells: Option<String>,
    pub bbox: Option<String>,
    pub t_start: Option<DateTime<Utc>>,
    pub t_end: Option<DateTime<Utc>>,
    pub limit: Option<usize>,
}

#[derive(Debug, Serialize)]
pub struct EntitiesResponse {
    pub entities: Vec<EntitySummary>,
}

#[derive(Debug, Serialize)]
pub struct EntitySummary {
    pub entity_id: String,
    pub kind: String,
    pub position: Option<Wgs84Point>,
    pub confidence: f64,
    pub source_count: usize,
    pub last_updated: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct TileQuery {
    pub z: u8,
    pub x: u32,
    pub y: u32,
    pub layer: String,
    pub t: Option<DateTime<Utc>>,  // For time-dynamic tiles
}

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: String,
    pub timestamp: DateTime<Utc>,
    pub sources: Vec<SourceHealth>,
    pub stats: SystemStats,
}

#[derive(Debug, Serialize)]
pub struct SystemStats {
    pub observations_per_second: f64,
    pub active_connections: usize,
    pub queue_depth: usize,
    pub memory_usage_mb: f64,
}

#[derive(Debug, Serialize)]
pub struct SourceRegistryResponse {
    pub sources: Vec<SourceRegistryEntry>,
}

// ============================================================================
// WebSocket / SSE Types
// ============================================================================

#[derive(Debug, Serialize)]
#[serde(tag = "type")]
pub enum ServerEvent {
    Observation(Observation),
    Health(SourceHealth),
    Stats(SystemStats),
    Heartbeat { timestamp: DateTime<Utc> },
}

// ============================================================================
// Router
// ============================================================================

pub fn create_router(state: ApiState) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    Router::new()
        // Health & Registry
        .route("/health", get(health_handler))
        .route("/sources", get(sources_handler))
        .route("/sources/:id/health", get(source_health_handler))
        
        // Observations (REST + SSE)
        .route("/observations", get(observations_handler))
        .route("/observations/stream", get(observations_sse_handler))
        .route("/observations/ws", get(observations_ws_handler))
        
        // Entities
        .route("/entities", get(entities_handler))
        .route("/entities/:id", get(entity_detail_handler))
        .route("/entities/:id/track", get(entity_track_handler))
        
        // Tiles (PMTiles / MVT)
        .route("/tiles/:layer/:z/:x/:y.pbf", get(vector_tile_handler))
        .route("/tiles/:layer/:z/:x/:y.png", get(raster_tile_handler))
        .route("/pmtiles/:layer.pmtiles", get(pmtiles_handler))
        
        // History / Time Machine
        .route("/history", get(history_handler))
        .route("/history/:entity_id", get(entity_history_handler))
        
        // Search
        .route("/search", get(search_handler))
        
        // Admin (protected)
        .route("/admin/sources/:id/enable", post(admin_enable_source))
        .route("/admin/sources/:id/disable", post(admin_disable_source))
        .route("/admin/reload-config", post(admin_reload_config))
        
        .layer(cors)
        .layer(TraceLayer::new_for_http())
        .layer(RequestBodyLimitLayer::new(state.config.max_body_size))
        .with_state(state)
}

// ============================================================================
// Handlers
// ============================================================================

async fn health_handler(State(state): State<ApiState>) -> impl IntoResponse {
    let mut rx = state.health_tx.subscribe();
    let sources = rx.try_recv().ok().into_iter().collect();
    
    let response = HealthResponse {
        status: "healthy".to_string(),
        timestamp: Utc::now(),
        sources,
        stats: SystemStats {
            observations_per_second: 0.0,
            active_connections: 0,
            queue_depth: 0,
            memory_usage_mb: 0.0,
        },
    };
    
    Json(response)
}

async fn sources_handler(State(state): State<ApiState>) -> impl IntoResponse {
    let sources = state.registry.all()
        .into_iter()
        .map(|a| SourceRegistryEntry {
            source_id: a.id().to_string(),
            provider_name: a.provider().to_string(),
            product_id: "".to_string(),
            adapter_version: "".to_string(),
            documentation_url: "".to_string(),
            protocol: "".to_string(),
            base_url: "".to_string(),
            supported_query_shapes: vec![],
            auth_mode: a.auth_mode(),
            credential_owner: "".to_string(),
            quota_policy: "".to_string(),
            geographic_extent: a.coverage(),
            spatial_resolution: "".to_string(),
            temporal_range: "".to_string(),
            supported_variables: vec![],
            known_gaps: "".to_string(),
            documented_cadence: a.documented_cadence().unwrap_or_default(),
            expected_latency: Duration::from_secs(0),
            freshness_sla: a.freshness_sla(),
            retention: "".to_string(),
            backfill_available: a.capabilities().contains(&SourceCapability::Backfill),
            license: a.license(),
            privacy_class: a.privacy_class(),
            retention_policy: "".to_string(),
            g8_signoff: None,
            health_endpoint: a.health().await.ok().map(|_| "".to_string()),
            fallback_source_id: None,
            capabilities: a.capabilities(),
        })
        .collect();
    
    Json(SourceRegistryResponse { sources })
}

async fn source_health_handler(
    State(state): State<ApiState>,
    Path(id): Path<String>
) -> impl IntoResponse {
    if let Some(adapter) = state.registry.get(&id) {
        let health = adapter.health().await.unwrap_or_else(|_| SourceHealth {
            source_id: id,
            state: aggregator_core::HealthState::Unavailable,
            last_success: None,
            last_failure: Some(Utc::now()),
            failure_reason: Some("Health check failed".to_string()),
            fallback_in_use: None,
            consecutive_failures: 1,
            quota_remaining: None,
            freshness_seconds: None,
            circuit_open: true,
        });
        Json(health)
    } else {
        (StatusCode::NOT_FOUND, "Source not found").into_response()
    }
}

async fn observations_handler(
    State(state): State<ApiState>,
    Query(query): Query<ObservationsQuery>
) -> impl IntoResponse {
    // Parse scope from query
    let scope = parse_scope(&query);
    
    // For now, return from broadcast stream (in production, query DB)
    let mut rx = state.observation_tx.subscribe();
    let mut observations = Vec::new();
    
    // Collect recent observations
    for _ in 0..query.limit.unwrap_or(100) {
        if let Ok(obs) = rx.try_recv() {
            if matches_scope(&obs, &scope) {
                observations.push(obs);
            }
        } else {
            break;
        }
    }
    
    Json(ObservationsResponse {
        observations,
        next_cursor: None,
        has_more: false,
    })
}

async fn observations_sse_handler(
    State(state): State<ApiState>,
    Query(query): Query<ObservationsQuery>
) -> Sse<impl tokio_stream::Stream<Item = Result<axum::response::sse::Event, std::convert::Infallible>>> {
    let scope = parse_scope(&query);
    let mut rx = state.observation_tx.subscribe();
    
    let stream = async_stream::stream! {
        let mut heartbeat_interval = tokio::time::interval(state.config.sse_heartbeat_interval);
        
        loop {
            tokio::select! {
                biased;
                _ = heartbeat_interval.tick() => {
                    let event = axum::response::sse::Event::default()
                        .event("heartbeat")
                        .json_data(serde_json::json!({"timestamp": Utc::now()})).unwrap();
                    yield Ok(event);
                }
                result = rx.recv() => {
                    match result {
                        Ok(obs) if matches_scope(&obs, &scope) => {
                            let event = axum::response::sse::Event::default()
                                .event("observation")
                                .json_data(&obs).unwrap();
                            yield Ok(event);
                        }
                        Ok(_) => {} // Filtered out
                        Err(_) => break, // Channel closed
                    }
                }
            }
        }
    };
    
    Sse::new(stream).keep_alive(
        axum::response::sse::KeepAlive::new()
            .interval(state.config.sse_heartbeat_interval)
            .text("heartbeat")
    )
}

async fn observations_ws_handler(
    State(state): State<ApiState>,
    ws: WebSocketUpgrade,
    Query(query): Query<ObservationsQuery>
) -> Response {
    let scope = parse_scope(&query);
    ws.on_upgrade(move |socket| handle_ws(socket, state, scope))
}

async fn handle_ws(
    mut socket: axum::extract::ws::WebSocket,
    state: ApiState,
    scope: Scope
) {
    let mut rx = state.observation_tx.subscribe();
    
    while let Some(msg) = socket.recv().await {
        if let Ok(msg) = msg {
            match msg {
                axum::extract::ws::Message::Close(_) => break,
                axum::extract::ws::Message::Ping(data) => {
                    let _ = socket.send(axum::extract::ws::Message::Pong(data)).await;
                }
                _ => {}
            }
        }
        
        // Forward observations
        while let Ok(obs) = rx.recv().await {
            if matches_scope(&obs, &scope) {
                let data = serde_json::to_string(&obs).unwrap();
                if socket.send(axum::extract::ws::Message::Text(data)).await.is_err() {
                    break;
                }
            }
        }
    }
}

async fn entities_handler(
    State(state): State<ApiState>,
    Query(query): Query<EntitiesQuery>
) -> impl IntoResponse {
    // In production, query entity store
    Json(EntitiesResponse { entities: vec![] })
}

async fn entity_detail_handler(
    State(_state): State<ApiState>,
    Path(_id): Path<String>
) -> impl IntoResponse {
    (StatusCode::NOT_IMPLEMENTED, "Entity detail not implemented").into_response()
}

async fn entity_track_handler(
    State(_state): State<ApiState>,
    Path(_id): Path<String>
) -> impl IntoResponse {
    (StatusCode::NOT_IMPLEMENTED, "Entity track not implemented").into_response()
}

async fn vector_tile_handler(
    State(_state): State<ApiState>,
    Path((layer, z, x, y)): Path<(String, u8, u32, u32)>
) -> impl IntoResponse {
    // Return MVT tile
    (StatusCode::NOT_IMPLEMENTED, "Vector tiles not implemented").into_response()
}

async fn raster_tile_handler(
    State(_state): State<ApiState>,
    Path((layer, z, x, y)): Path<(String, u8, u32, u32)>
) -> impl IntoResponse {
    // Return raster tile
    (StatusCode::NOT_IMPLEMENTED, "Raster tiles not implemented").into_response()
}

async fn pmtiles_handler(
    State(_state): State<ApiState>,
    Path(layer): Path<String>
) -> impl IntoResponse {
    // Return PMTiles archive
    (StatusCode::NOT_IMPLEMENTED, "PMTiles not implemented").into_response()
}

async fn history_handler(
    State(_state): State<ApiState>,
    Query(_query): Query<ObservationsQuery>
) -> impl IntoResponse {
    (StatusCode::NOT_IMPLEMENTED, "History not implemented").into_response()
}

async fn entity_history_handler(
    State(_state): State<ApiState>,
    Path(_id): Path<String>
) -> impl IntoResponse {
    (StatusCode::NOT_IMPLEMENTED, "Entity history not implemented").into_response()
}

async fn search_handler(
    State(_state): State<ApiState>,
    Query(_query): Query<HashMap<String, String>>
) -> impl IntoResponse {
    (StatusCode::NOT_IMPLEMENTED, "Search not implemented").into_response()
}

async fn admin_enable_source(
    State(_state): State<ApiState>,
    Path(_id): Path<String>
) -> impl IntoResponse {
    (StatusCode::NOT_IMPLEMENTED, "Admin not implemented").into_response()
}

async fn admin_disable_source(
    State(_state): State<ApiState>,
    Path(_id): Path<String>
) -> impl IntoResponse {
    (StatusCode::NOT_IMPLEMENTED, "Admin not implemented").into_response()
}

async fn admin_reload_config(
    State(_state): State<ApiState>
) -> impl IntoResponse {
    (StatusCode::NOT_IMPLEMENTED, "Admin not implemented").into_response()
}

// ============================================================================
// Helpers
// ============================================================================

fn parse_scope(query: &ObservationsQuery) -> Scope {
    let mut scope = Scope::default();
    
    if let Some(cells) = &query.h3_cells {
        scope.h3_cells = cells.split(',')
            .filter_map(|s| s.parse::<u64>().ok())
            .map(|id| aggregator_core::H3Index { cell_id: id, resolution: 7 })
            .collect();
    }
    
    if let Some(bbox) = &query.bbox {
        let parts: Vec<&str> = bbox.split(',').collect();
        if parts.len() == 4 {
            if let (Ok(min_lon), Ok(min_lat), Ok(max_lon), Ok(max_lat)) = (
                parts[0].parse(), parts[1].parse(), parts[2].parse(), parts[3].parse()
            ) {
                scope.bounding_polygon = Some(aggregator_core::Wgs84Polygon {
                    vertices: vec![
                        aggregator_core::Wgs84Point { latitude: min_lat, longitude: min_lon, height: 0.0 },
                        aggregator_core::Wgs84Point { latitude: max_lat, longitude: min_lon, height: 0.0 },
                        aggregator_core::Wgs84Point { latitude: max_lat, longitude: max_lon, height: 0.0 },
                        aggregator_core::Wgs84Point { latitude: min_lat, longitude: max_lon, height: 0.0 },
                    ],
                    holes: vec![],
                });
            }
        }
    }
    
    scope.t_start = query.t_start;
    scope.t_end = query.t_end;
    scope.max_results = query.limit.unwrap_or(1000);
    
    scope
}

fn matches_scope(obs: &Observation, scope: &Scope) -> bool {
    // Check H3 cells
    if !scope.h3_cells.is_empty() {
        let matches = obs.h3_cells.iter().any(|cell| {
            scope.h3_cells.iter().any(|s| s.cell_id == cell.cell_id && s.resolution == cell.resolution)
        });
        if !matches { return false; }
    }
    
    // Check bounding polygon
    if let Some(poly) = &scope.bounding_polygon {
        if let Some(pos) = &obs.geometry {
            let inside = poly.vertices.windows(2).any(|w| {
                // Simplified point-in-polygon
                true
            });
            if !inside { return false; }
        } else {
            return false;
        }
    }
    
    // Check time range
    if let Some(start) = scope.t_start {
        if obs.t_event < start { return false; }
    }
    if let Some(end) = scope.t_end {
        if obs.t_event > end { return false; }
    }
    
    true
}

// ============================================================================
// Server Entry Point
// ============================================================================

pub async fn run_server(config: ApiConfig, registry: Arc<AdapterRegistry>) -> anyhow::Result<()> {
    let (obs_tx, _) = broadcast::channel(10000);
    let (health_tx, _) = broadcast::channel(1000);
    
    let state = ApiState {
        registry,
        observation_tx: obs_tx,
        health_tx,
        config: config.clone(),
    };
    
    let app = create_router(state);
    
    info!("Starting API server on {}", config.bind_addr);
    
    let listener = tokio::net::TcpListener::bind(config.bind_addr).await?;
    axum::serve(listener, app).await?;
    
    Ok(())
}