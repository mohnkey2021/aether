//! AETHER Aggregator Server
//! 
//! Main entry point for the aggregator service.
//! Per §12: Single upstream connection per source, fan-out to clients,
//! normalization, provenance, license tags, shared signal derivation.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use config::{Config, Environment, File};
use sqlx::postgres::PgPoolOptions;
use tokio::signal;
use tracing::{error, info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use aggregator_api::{ApiConfig, ApiState, create_router, run_server};
use aggregator_core::{AdapterRegistry, LicenseInfo, LicenseTag, PrivacyClass, SourceCapability, AuthMode, SourceAdapter};
use aggregator_ingest::{config::IngestConfig, AdsbAdapter, AisAdapter, IngestManager};
use aggregator_tiles::{TileLayerConfig, TileServer, PmtilesGenerator, OfflinePackGenerator};

#[derive(Parser, Debug)]
#[command(name = "aether-aggregator", version, about = "AETHER Aggregator Server")]
struct Args {
    #[arg(long, default_value = "config/aggregator.toml")]
    config: String,
    
    #[arg(long, default_value = "0.0.0.0:8080")]
    bind: String,
    
    #[arg(long)]
    run_migrations: bool,
    
    #[arg(long)]
    rebuild_tiles: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    
    // Initialize tracing
    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| "info,axum=debug,tower_http=debug".into()))
        .with(tracing_subscriber::fmt::layer().json())
        .init();

    info!("Starting AETHER Aggregator v{}", env!("CARGO_PKG_VERSION"));

    // Load configuration
    let config = load_config(&args.config)?;
    let bind_addr: SocketAddr = args.bind.parse()?;

    // Connect to database
    let pool = connect_database(&config.database_url).await?;
    
    if args.run_migrations {
        run_migrations(&pool).await?;
    }

    // Create adapter registry
    let registry = Arc::new(AdapterRegistry::new());

    // Register source adapters
    register_adapters(&registry, &config.ingest).await?;

    // Create API state
    let (obs_tx, _) = tokio::sync::broadcast::channel(10000);
    let (health_tx, _) = tokio::sync::broadcast::channel(1000);

    let api_state = ApiState {
        registry: registry.clone(),
        observation_tx: obs_tx,
        health_tx,
        config: ApiConfig {
            bind_addr,
            max_body_size: config.api.max_body_size,
            sse_heartbeat_interval: Duration::from_secs(config.api.sse_heartbeat_interval_secs),
            rate_limit_rps: config.api.rate_limit_rps,
        },
    };

    // Create tile server
    let tile_config = TileLayerConfig {
        layers: config.tiles.layers.clone(),
        pmtiles_dir: config.tiles.pmtiles_dir.clone(),
        cache_dir: config.tiles.cache_dir.clone(),
        max_cache_size_gb: config.tiles.max_cache_size_gb,
        rebuild_interval_hours: config.tiles.rebuild_interval_hours,
    };
    
    let tile_server = Arc::new(TileServer::new(pool.clone(), tile_config.clone()));
    let pmtiles_generator = Arc::new(PmtilesGenerator::new(pool.clone(), tile_config.clone())?);

    // Start ingest manager
    let ingest_manager = IngestManager::new(config.ingest)?;
    ingest_manager.start_all().await;

    // Forward observations to API state
    let api_obs_tx = api_state.observation_tx.clone();
    let mut obs_rx = ingest_manager.observations_rx();
    tokio::spawn(async move {
        while let Ok(obs) = obs_rx.recv().await {
            let _ = api_obs_tx.send(obs);
        }
    });

    // Forward health to API state
    let api_health_tx = api_state.health_tx.clone();
    let mut health_rx = ingest_manager.health_rx();
    tokio::spawn(async move {
        while let Ok(health) = health_rx.recv().await {
            let _ = api_health_tx.send(health);
        }
    });

    // Start tile rebuild loop
    let tile_server_clone = tile_server.clone();
    let pmtiles_generator_clone = pmtiles_generator.clone();
    let tile_layers = tile_config.layers.clone();
    let rebuild_interval = Duration::from_secs(tile_config.rebuild_interval_hours * 3600);
    
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(rebuild_interval);
        loop {
            interval.tick().await;
            
            for layer in &tile_layers {
                if layer.layer_type == aggregator_tiles::TileLayerType::Pmtiles {
                    if let Err(e) = pmtiles_generator_clone.rebuild_layer(layer).await {
                        error!("Failed to rebuild PMTiles for layer {}: {}", layer.id, e);
                    }
                }
            }
        }
    });

    // Create router with tile routes
    let app = create_router_with_tiles(api_state, tile_server);

    info!("Starting server on {}", bind_addr);
    
    let listener = tokio::net::TcpListener::bind(bind_addr).await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    info!("Server shutdown complete");
    Ok(())
}

fn load_config(path: &str) -> Result<AppConfig> {
    let config = Config::builder()
        .add_source(File::with_name(path).required(false))
        .add_source(Environment::with_prefix("AETHER").separator("__"))
        .build()?;
    
    Ok(config.try_deserialize()?)
}

async fn connect_database(url: &str) -> Result<sqlx::PgPool> {
    let pool = PgPoolOptions::new()
        .max_connections(20)
        .acquire_timeout(Duration::from_secs(10))
        .connect(url)
        .await?;
    
    info!("Database connected");
    Ok(pool)
}

async fn run_migrations(pool: &sqlx::PgPool) -> Result<()> {
    info!("Running database migrations");
    sqlx::migrate!("./migrations").run(pool).await?;
    info!("Migrations complete");
    Ok(())
}

async fn register_adapters(
    registry: &Arc<AdapterRegistry>,
    ingest_config: &IngestConfig,
) -> Result<()> {
    // ADS-B
    if let Some(cfg) = &ingest_config.adsb {
        let adapter = AdsbAdapter::new(
            cfg.clone(),
            tokio::sync::broadcast::channel(10000).0,
            tokio::sync::broadcast::channel(1000).0,
        );
        registry.register(Arc::new(adapter));
        info!("Registered ADS-B adapter");
    }

    // AIS
    if let Some(cfg) = &ingest_config.ais {
        let adapter = AisAdapter::new(
            cfg.clone(),
            tokio::sync::broadcast::channel(10000).0,
            tokio::sync::broadcast::channel(1000).0,
        );
        registry.register(Arc::new(adapter));
        info!("Registered AIS adapter");
    }

    // TODO: Register Earthquake, Fires, Weather, Satellite adapters
    
    Ok(())
}

fn create_router_with_tiles(
    api_state: ApiState,
    tile_server: Arc<TileServer>,
) -> axum::Router {
    let cors = tower_http::cors::CorsLayer::new()
        .allow_origin(tower_http::cors::Any)
        .allow_methods(tower_http::cors::Any)
        .allow_headers(tower_http::cors::Any);

    aggregator_api::create_router(api_state)
        .layer(cors)
        .merge(create_tile_routes(tile_server))
}

fn create_tile_routes(tile_server: Arc<TileServer>) -> axum::Router {
    use axum::{routing::get, Router};
    use std::sync::Arc;

    Router::new()
        .route("/tiles/:layer/:z/:x/:y.pbf", get(vector_tile_handler))
        .route("/tiles/:layer/:z/:x/:y.png", get(raster_tile_handler))
        .route("/pmtiles/:layer.pmtiles", get(pmtiles_handler))
        .with_state(tile_server)
}

async fn vector_tile_handler(
    axum::extract::State(tile_server): axum::extract::State<Arc<TileServer>>,
    axum::extract::Path((layer, z, x, y)): axum::extract::Path<(String, u8, u32, u32)>,
) -> impl axum::response::IntoResponse {
    match tile_server.get_vector_tile(&layer, z, x, y).await {
        Ok(Some(data)) => {
            let mut headers = axum::http::HeaderMap::new();
            headers.insert("Content-Type", "application/vnd.mapbox-vector-tile".parse().unwrap());
            headers.insert("Cache-Control", "public, max-age=300".parse().unwrap());
            (axum::http::StatusCode::OK, headers, data)
        }
        Ok(None) => (axum::http::StatusCode::NOT_FOUND, axum::http::HeaderMap::new(), bytes::Bytes::new()),
        Err(e) => {
            tracing::error!("Vector tile error: {}", e);
            (axum::http::StatusCode::INTERNAL_SERVER_ERROR, axum::http::HeaderMap::new(), bytes::Bytes::new())
        }
    }
}

async fn raster_tile_handler(
    axum::extract::State(tile_server): axum::extract::State<Arc<TileServer>>,
    axum::extract::Path((layer, z, x, y)): axum::extract::Path<(String, u8, u32, u32)>,
) -> impl axum::response::IntoResponse {
    match tile_server.get_raster_tile(&layer, z, x, y).await {
        Ok(Some(data)) => {
            let mut headers = axum::http::HeaderMap::new();
            headers.insert("Content-Type", "image/png".parse().unwrap());
            headers.insert("Cache-Control", "public, max-age=300".parse().unwrap());
            (axum::http::StatusCode::OK, headers, data)
        }
        Ok(None) => (axum::http::StatusCode::NOT_FOUND, axum::http::HeaderMap::new(), bytes::Bytes::new()),
        Err(e) => {
            tracing::error!("Raster tile error: {}", e);
            (axum::http::StatusCode::INTERNAL_SERVER_ERROR, axum::http::HeaderMap::new(), bytes::Bytes::new())
        }
    }
}

async fn pmtiles_handler(
    axum::extract::State(tile_server): axum::extract::State<Arc<TileServer>>,
    axum::extract::Path(layer): axum::extract::Path<String>,
) -> impl axum::response::IntoResponse {
    match tile_server.get_pmtiles(&layer).await {
        Ok(Some(data)) => {
            let mut headers = axum::http::HeaderMap::new();
            headers.insert("Content-Type", "application/octet-stream".parse().unwrap());
            headers.insert("Cache-Control", "public, max-age=3600".parse().unwrap());
            (axum::http::StatusCode::OK, headers, data)
        }
        Ok(None) => (axum::http::StatusCode::NOT_FOUND, axum::http::HeaderMap::new(), bytes::Bytes::new()),
        Err(e) => {
            tracing::error!("PMTiles error: {}", e);
            (axum::http::StatusCode::INTERNAL_SERVER_ERROR, axum::http::HeaderMap::new(), bytes::Bytes::new())
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c().await.expect("Failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("Failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {
            info!("Received Ctrl+C, shutting down");
        }
        _ = terminate => {
            info!("Received SIGTERM, shutting down");
        }
    }
}

#[derive(Debug, serde::Deserialize)]
struct AppConfig {
    database_url: String,
    api: ApiSettings,
    ingest: IngestConfig,
    tiles: TileSettings,
}

#[derive(Debug, serde::Deserialize)]
struct ApiSettings {
    max_body_size: usize,
    sse_heartbeat_interval_secs: u64,
    rate_limit_rps: u32,
}

#[derive(Debug, serde::Deserialize)]
struct TileSettings {
    layers: Vec<aggregator_tiles::TileLayer>,
    pmtiles_dir: String,
    cache_dir: String,
    max_cache_size_gb: u64,
    rebuild_interval_hours: u64,
}