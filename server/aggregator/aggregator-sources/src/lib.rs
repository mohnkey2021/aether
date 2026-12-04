//! AETHER Aggregator Sources
//! 
//! Per §22: Expanded source catalog — 39 source families
//! Each source implements the SourceAdapter trait with capability discovery,
//! resilience patterns, and Gate G8 license tracking

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::Stream;
use h3o::{CellIndex, Resolution};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, Mutex};
use tracing::{debug, info, warn};
use uuid::Uuid;

use aggregator_core::{
    Observation, Provenance, LicenseInfo, LicenseTag, PrivacyClass, QualityFlags,
    ObservationQuality, Wgs84Point, Wgs84Polygon, Uncertainty, H3Index,
    SourceAdapter, Scope, PollResult, Page, TimeRange, SourceHealth, HealthState,
    CapabilityManifest, SourceCapability, AuthMode, AdapterRegistry,
};

// ============================================================================
// Source Family Registry (§22)
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceFamily {
    pub id: u8,
    pub name: String,
    pub description: String,
    pub core_access_path: String,
    pub latency_access_friction: String,
    pub license_status: LicenseStatus,
    pub privacy_class: PrivacyClass,
    pub capabilities: Vec<SourceCapability>,
    pub fallback_sources: Vec<String>,
    pub gate_g8_required: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LicenseStatus {
    PublicDomain,
    OpenLicense,
    FairUse,
    RequiresKey,
    Restricted,
    NonCommercial,
}

// All 39 source families from v2.1 §22
pub fn all_source_families() -> Vec<SourceFamily> {
    vec![
        // 1. Atmospheric observations
        SourceFamily {
            id: 1,
            name: "Atmospheric Observations".to_string(),
            description: "Temperature, humidity, pressure, wind, precipitation, visibility, station observations and forecasts".to_string(),
            core_access_path: "ECCC MSC GeoMet / MSC Datamart; NOAA NWS API; national meteorological services; Open-Meteo".to_string(),
            latency_access_friction: "Prefer Datamart push where available; otherwise cache-aware incremental requests. Public Canadian MSC open data is anonymous/free; dedicated feeds cost-recovered.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Stream, SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec!["Open-Meteo".to_string()],
            gate_g8_required: true,
        },
        // 2. Weather radar / storm cells
        SourceFamily {
            id: 2,
            name: "Weather Radar / Storm Cells".to_string(),
            description: "Radar reflectivity, precipitation, storm motion, hail/wind indicators".to_string(),
            core_access_path: "National met service radar products via OGC WMS/WMTS/WCS, file distribution or documented APIs".to_string(),
            latency_access_friction: "Fetch only new frames/tiles; retain short regional frame buffer. Radar cadence and coverage are provider-defined.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Stream],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 3. Air quality / smoke
        SourceFamily {
            id: 3,
            name: "Air Quality / Smoke".to_string(),
            description: "PM2.5/PM10, ozone, NO2, SO2, CO, AQHI, smoke products".to_string(),
            core_access_path: "ECCC air-quality products, provincial monitoring networks, AirNow and satellite aerosol products".to_string(),
            latency_access_friction: "Station deltas plus gridded/satellite overlays. Sensor network density and publication intervals vary.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec!["AirNow".to_string()],
            gate_g8_required: true,
        },
        // 4. Lightning
        SourceFamily {
            id: 4,
            name: "Lightning".to_string(),
            description: "Lightning detections, strike density and storm electrical activity".to_string(),
            core_access_path: "Licensed lightning-network feed or official meteorological products".to_string(),
            latency_access_friction: "Persistent stream where contract permits; otherwise provider cadence. Comprehensive low-latency networks often commercial/licensed.".to_string(),
            license_status: LicenseStatus::RequiresKey,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Stream, SourceCapability::Poll],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 5. Climate / drought
        SourceFamily {
            id: 5,
            name: "Climate / Drought".to_string(),
            description: "Climate normals, anomalies, precipitation/temperature trends, drought indices, snowpack and soil-moisture histories".to_string(),
            core_access_path: "ECCC/MSC archives, NOAA climate datasets, NASA Earthdata and Copernicus products".to_string(),
            latency_access_friction: "Scheduled archive sync and regional precomputation. Historical data is not a live feed.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Backfill, SourceCapability::Poll],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 6. Earthquakes / seismology
        SourceFamily {
            id: 6,
            name: "Earthquakes / Seismology".to_string(),
            description: "Event origin, magnitude, depth, location, shakemaps and waveform data".to_string(),
            core_access_path: "USGS FDSN event service and real-time GeoJSON; Natural Resources Canada earthquake products; EMSC feeds".to_string(),
            latency_access_friction: "Use real-time event feeds for discovery, then retrieve event details. Waveform access varies; preserve preliminary/revised status.".to_string(),
            license_status: LicenseStatus::PublicDomain,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill, SourceCapability::Health],
            fallback_sources: vec!["EMSC".to_string(), "NRCan".to_string()],
            gate_g8_required: true,
        },
        // 7. Volcanoes
        SourceFamily {
            id: 7,
            name: "Volcanoes".to_string(),
            description: "Volcano alert levels, eruption notices, ash advisories, thermal anomalies, deformation and unrest reports".to_string(),
            core_access_path: "USGS Volcano API/notifications, national geological agencies, VAAC advisories and satellite observations".to_string(),
            latency_access_friction: "Monitor official alert publications and satellite product arrivals. Satellite overpass and cloud cover constrain detection.".to_string(),
            license_status: LicenseStatus::PublicDomain,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Stream],
            fallback_sources: vec!["VAAC".to_string()],
            gate_g8_required: true,
        },
        // 8. Hydrology / floods
        SourceFamily {
            id: 8,
            name: "Hydrology / Floods".to_string(),
            description: "River stage, streamflow, reservoir level, water quality, flood extent and forecast products".to_string(),
            core_access_path: "ECCC hydrometric services, USGS Water APIs, provincial hydrology and official flood bulletins".to_string(),
            latency_access_friction: "Station updates/polling plus event alerts; combine observations with modelled flood extent. Gauge cadence and telemetry outages vary.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill, SourceCapability::Stream],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 9. Coastal / tsunami / marine hazards
        SourceFamily {
            id: 9,
            name: "Coastal / Tsunami / Marine Hazards".to_string(),
            description: "Tsunami warnings, storm surge, tides, currents, sea level, sea ice and navigation hazards".to_string(),
            core_access_path: "Canada e-Navigation, DFO IWLS API, NOAA ocean services and national warning centres".to_string(),
            latency_access_friction: "CAP/NAVWARN-style event ingestion plus station/tide APIs. Some chart products have separate terms.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Stream],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 10. Landslide / avalanche / terrain hazards
        SourceFamily {
            id: 10,
            name: "Landslide / Avalanche / Terrain Hazards".to_string(),
            description: "Landslide reports, slope susceptibility, avalanche bulletins, snowpack instability and debris-flow risk".to_string(),
            core_access_path: "NRCan/provincial geological data, public avalanche centres, DEM/LiDAR and satellite ground-change products".to_string(),
            latency_access_friction: "Static susceptibility layers plus weather/snow observations; official bulletins are event updates. Regional coverage differs.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 11. Earth observation imagery
        SourceFamily {
            id: 11,
            name: "Earth Observation Imagery".to_string(),
            description: "Sentinel/Landsat imagery, land change, vegetation, flood/fire impacts, surface temperature and urban growth".to_string(),
            core_access_path: "Copernicus Data Space STAC/OData, Sentinel Hub APIs, NASA Earthdata and USGS Landsat services".to_string(),
            latency_access_friction: "Discover new acquisitions, process AOIs in provider cloud where possible, retrieve only needed assets. Free tiers/quotas and authentication apply.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 12. Satellite orbital catalogue
        SourceFamily {
            id: 12,
            name: "Satellite Orbital Catalogue".to_string(),
            description: "TLE/GP elements, public object catalogue, launches, re-entry and orbital state".to_string(),
            core_access_path: "CelesTrak GP data services; Space-Track authenticated catalog and authorized products".to_string(),
            latency_access_friction: "Refresh elements on publication schedule, then propagate locally. Space-Track registration/terms apply.".to_string(),
            license_status: LicenseStatus::PublicDomain,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec!["Space-Track".to_string()],
            gate_g8_required: true,
        },
        // 13. Space weather
        SourceFamily {
            id: 13,
            name: "Space Weather".to_string(),
            description: "Solar flares, CME, solar wind, geomagnetic storms, radiation alerts and radio/GNSS impact advisories".to_string(),
            core_access_path: "NOAA SWPC JSON, text and image product services; NCEI archive; national space-weather centres".to_string(),
            latency_access_friction: "Monitor official product updates; store issued/valid/expiry times. Product-specific cadence; alerts authoritative within defined scope.".to_string(),
            license_status: LicenseStatus::PublicDomain,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Stream],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 14. Orbital conjunction / debris
        SourceFamily {
            id: 14,
            name: "Orbital Conjunction / Debris".to_string(),
            description: "Public orbital objects, predicted close approaches and re-entry forecasts".to_string(),
            core_access_path: "Space-Track and other authorized orbital-data services; use public catalog elements for independent screening only".to_string(),
            latency_access_friction: "Periodic catalogue refresh and local propagation. High-quality conjunction assessment may require authorized services.".to_string(),
            license_status: LicenseStatus::RequiresKey,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 15. Aviation weather
        SourceFamily {
            id: 15,
            name: "Aviation Weather".to_string(),
            description: "METAR, TAF, PIREP/AIREP, SIGMET, AIRMET, winds aloft and airport weather".to_string(),
            core_access_path: "AviationWeather.gov Data API and cache files; national meteorological aviation feeds".to_string(),
            latency_access_friction: "Use cache files for broad current datasets and scoped REST for regional queries. API documents request limits.".to_string(),
            license_status: LicenseStatus::PublicDomain,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 16. NOTAM / airspace notices
        SourceFamily {
            id: 16,
            name: "NOTAM / Airspace Notices".to_string(),
            description: "NOTAMs, runway closures, temporary restrictions, navigation aid outages and airspace changes".to_string(),
            core_access_path: "Authorized national aviation data services and ICAO-authorized interfaces".to_string(),
            latency_access_friction: "Incremental retrieval, validity windows and expiry handling. Access is jurisdiction-dependent; registration/fees may apply.".to_string(),
            license_status: LicenseStatus::RequiresKey,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 17. Maritime movement / AIS
        SourceFamily {
            id: 17,
            name: "Maritime Movement / AIS".to_string(),
            description: "Vessel positions and static/voyage messages where lawfully distributed".to_string(),
            core_access_path: "AISStream or licensed regional AIS providers; own receiver via authorized RTL-SDR/AIS receiver plugin".to_string(),
            latency_access_friction: "Single upstream connection per provider, geographic/message filters, bounded fan-out. API keys, fair-use and redistribution rights must be verified.".to_string(),
            license_status: LicenseStatus::FairUse,
            privacy_class: PrivacyClass::PublicSensitive,
            capabilities: vec![SourceCapability::Stream, SourceCapability::Health],
            fallback_sources: vec!["Regional AIS".to_string(), "RTL-SDR plugin".to_string()],
            gate_g8_required: true,
        },
        // 18. Ports / marine operations
        SourceFamily {
            id: 18,
            name: "Ports / Marine Operations".to_string(),
            description: "Port arrival/departure notices, congestion, marine weather, navigational hazards and public port advisories".to_string(),
            core_access_path: "Port authority open data, Canada e-Navigation, national marine services and authorized port APIs".to_string(),
            latency_access_friction: "Webhooks/feeds where offered; otherwise incremental updates. Operational port systems are not public by default.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Stream],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 19. Roads / highways
        SourceFamily {
            id: 19,
            name: "Roads / Highways".to_string(),
            description: "Closures, incidents, construction, traffic flow, travel times and road conditions".to_string(),
            core_access_path: "Provincial DOT/511 feeds, municipal open data, WZDx where published and licensed traffic APIs".to_string(),
            latency_access_friction: "Incident push feeds where available; scheduled regional refresh for conditions. Some commercial traffic products require paid keys.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Stream],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 20. Rail / public transit
        SourceFamily {
            id: 20,
            name: "Rail / Public Transit".to_string(),
            description: "Vehicle positions, trip updates, delays, cancellations, service alerts and schedules".to_string(),
            core_access_path: "GTFS static and GTFS-Realtime Protocol Buffer feeds; agency APIs".to_string(),
            latency_access_friction: "Fetch feed at agency-published cadence; decode changed entities and retain last-known state. Agency terms, API keys and feed freshness differ.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 21. Electrical grid / energy
        SourceFamily {
            id: 21,
            name: "Electrical Grid / Energy".to_string(),
            description: "Demand, generation mix, interconnector flows, renewable output and public grid alerts".to_string(),
            core_access_path: "EIA Open Data API v2, ISO/RTO open portals and provincial utility/system-operator releases".to_string(),
            latency_access_friction: "Query only needed series/date ranges; cache historical series. API registration may be required; granular control-room telemetry is not public.".to_string(),
            license_status: LicenseStatus::PublicDomain,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 22. Utility outages
        SourceFamily {
            id: 22,
            name: "Utility Outages".to_string(),
            description: "Public outage areas, customer counts, restoration estimates and planned maintenance".to_string(),
            core_access_path: "Official utility outage maps/APIs and public notices".to_string(),
            latency_access_friction: "Prefer incident APIs/webhooks; do not scrape map tiles as substitute for API. Coverage and update frequency are utility-specific.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Stream],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 23. Internet outages / BGP
        SourceFamily {
            id: 23,
            name: "Internet Outages / BGP".to_string(),
            description: "Regional connectivity anomalies, BGP route changes, AS reachability and public outage indicators".to_string(),
            core_access_path: "IODA documented APIs/data, RIPE RIS Live WebSocket, RouteViews and Cloudflare Radar products".to_string(),
            latency_access_friction: "Stream BGP updates where offered; aggregate signals spatially and temporally. Provider datasets have distinct coverage, delay and terms.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Stream, SourceCapability::Poll],
            fallback_sources: vec!["RIPE RIS".to_string(), "RouteViews".to_string()],
            gate_g8_required: true,
        },
        // 24. Telecom / spectrum notices
        SourceFamily {
            id: 24,
            name: "Telecom / Spectrum Notices".to_string(),
            description: "Public carrier outage notices, spectrum allocations, interference advisories and regulator notices".to_string(),
            core_access_path: "Telecom regulator open data, carrier status pages/APIs and public spectrum databases".to_string(),
            latency_access_friction: "Event notice ingestion plus periodic registry updates. Carrier internal telemetry and subscriber data are not accessible or in scope.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 25. Industrial / critical infrastructure incidents
        SourceFamily {
            id: 25,
            name: "Industrial / Critical Infrastructure Incidents".to_string(),
            description: "Publicly reported industrial accidents, pipeline incidents, dam notices, environmental releases and facility inventories".to_string(),
            core_access_path: "Regulator incident databases, environmental registries, official operator notices and public geospatial inventories".to_string(),
            latency_access_friction: "Event-driven notices plus periodic facility refresh. Private OT/SCADA networks and non-public operational systems are excluded.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 26. Global news / public events
        SourceFamily {
            id: 26,
            name: "Global News / Public Events".to_string(),
            description: "Public disaster reports, government announcements, diplomatic events, public demonstrations and major incidents".to_string(),
            core_access_path: "GDELT, RSS/Atom feeds, official press releases and institutional publications".to_string(),
            latency_access_friction: "RSS/webhooks where offered; otherwise incremental polling and deduplication. Treat all text as untrusted input; preserve source URL and publication time.".to_string(),
            license_status: LicenseStatus::FairUse,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Stream],
            fallback_sources: vec!["RSS feeds".to_string()],
            gate_g8_required: true,
        },
        // 27. Emergency / public alerts
        SourceFamily {
            id: 27,
            name: "Emergency / Public Alerts".to_string(),
            description: "Evacuation, severe weather, public safety, hazardous-material and civil emergency alerts".to_string(),
            core_access_path: "CAP 1.2 feeds, ECCC/MSC alerts, NOAA NWS alerts and provincial/municipal emergency channels".to_string(),
            latency_access_friction: "Poll alert indexes or subscribe to push where documented; process update/cancel/expiry semantics. Official alerts can be primary evidence; verify geography and effective times.".to_string(),
            license_status: LicenseStatus::PublicDomain,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Stream, SourceCapability::Poll, SourceCapability::Health],
            fallback_sources: vec!["NOAA NWS".to_string(), "Provincial".to_string()],
            gate_g8_required: true,
        },
        // 28. Public health / environmental advisories
        SourceFamily {
            id: 28,
            name: "Public Health / Environmental Advisories".to_string(),
            description: "Drinking-water advisories, beach closures, algal blooms, recalls, heat health and contamination notices".to_string(),
            core_access_path: "Public health agencies, provincial/municipal open data, federal registries and official bulletins".to_string(),
            latency_access_friction: "Event feed if offered; otherwise scheduled change detection. Only public aggregate advisories; no personal health records.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 29. Population / urban statistics
        SourceFamily {
            id: 29,
            name: "Population / Urban Statistics".to_string(),
            description: "Census population, density, commuting aggregates, urban expansion and regional economic indicators".to_string(),
            core_access_path: "Statistics Canada, census geographies, municipal open data and public aggregate datasets".to_string(),
            latency_access_friction: "Periodic bulk/API refresh and local spatial indexing. Aggregate statistics only; no person-level mobility records.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 30. Public events / gatherings
        SourceFamily {
            id: 30,
            name: "Public Events / Gatherings".to_string(),
            description: "Published event schedules, venue notices, official attendance estimates and associated road closures".to_string(),
            core_access_path: "Municipal calendars, public venue feeds, event APIs and official traffic notices".to_string(),
            latency_access_friction: "Calendar sync, RSS or webhooks where supported. Respect API terms; do not infer identities or track attendees.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Stream],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 31. Geographic base layers
        SourceFamily {
            id: 31,
            name: "Geographic Base Layers".to_string(),
            description: "Terrain, roads, buildings, land use, boundaries, water bodies, bridges and public infrastructure".to_string(),
            core_access_path: "OpenStreetMap, national/provincial GIS, OGC API Features/Tiles, PMTiles and public DEM products".to_string(),
            latency_access_friction: "Regional tile packs and incremental changesets. Observe ODbL attribution/share-alike obligations and dataset-specific licenses.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 32. Bathymetry / hydrography
        SourceFamily {
            id: 32,
            name: "Bathymetry / Hydrography".to_string(),
            description: "Seafloor elevation, coastal depth, hydrographic features and public survey products".to_string(),
            core_access_path: "GEBCO, NOAA bathymetry, Canadian Hydrographic Service and e-Navigation catalogues".to_string(),
            latency_access_friction: "Bulk regional tiles and periodic survey refresh. Detailed nautical chart products may have distinct use/distribution restrictions.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 33. Soil / vegetation / agriculture
        SourceFamily {
            id: 33,
            name: "Soil / Vegetation / Agriculture".to_string(),
            description: "Soil moisture/type, vegetation indices, crop stress, forest cover, drought and land degradation".to_string(),
            core_access_path: "NASA Earthdata, Copernicus, SoilGrids and government agricultural datasets".to_string(),
            latency_access_friction: "Process new satellite acquisitions and periodic model products; cache derived regional indicators. Distinguish observed from modelled values.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 34. Building / infrastructure change
        SourceFamily {
            id: 34,
            name: "Building / Infrastructure Change".to_string(),
            description: "Construction, demolition, building footprint changes, road expansion and land-use changes".to_string(),
            core_access_path: "Municipal permits/open data, planning records, OSM changesets and satellite imagery".to_string(),
            latency_access_friction: "Compare periodic snapshots and imagery; refresh permit feeds incrementally. Municipal completeness varies; satellite change is not proof of permit or legal status.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Poll, SourceCapability::Backfill],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 35. 3D reconstruction / LiDAR
        SourceFamily {
            id: 35,
            name: "3D Reconstruction / LiDAR".to_string(),
            description: "Terrain/building meshes, point clouds, public LiDAR, photogrammetry and surface change".to_string(),
            core_access_path: "Government LiDAR repositories, public elevation services, Copernicus and licensed photogrammetry sources".to_string(),
            latency_access_friction: "Aggregator/edge processing, region-based jobs and compressed 3D tile delivery. Large point clouds are background jobs; check source licensing and resolution.".to_string(),
            license_status: LicenseStatus::RequiresKey,
            privacy_class: PrivacyClass::Public,
            capabilities: vec![SourceCapability::Backfill, SourceCapability::Poll],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 36. Personal environmental sensors
        SourceFamily {
            id: 36,
            name: "Personal Environmental Sensors".to_string(),
            description: "User-owned temperature, humidity, pressure, air quality, noise, light, leak and smoke sensors".to_string(),
            core_access_path: "Local BLE, USB, LAN, MQTT or documented manufacturer APIs; optional Home Assistant gateway".to_string(),
            latency_access_friction: "Local event subscriptions and direct LAN polling; no cloud relay if supported local protocol exists. Requires explicit device ownership/authorization.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::UserPrivate,
            capabilities: vec![SourceCapability::Stream, SourceCapability::Poll, SourceCapability::LocalAuth],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 37. User-owned weather stations
        SourceFamily {
            id: 37,
            name: "User-Owned Weather Stations".to_string(),
            description: "Local wind, rainfall, temperature, humidity, solar radiation and soil conditions".to_string(),
            core_access_path: "Local station protocol, MQTT, Home Assistant or manufacturer API with user authorization".to_string(),
            latency_access_friction: "Local LAN-first ingestion; timestamp and calibration metadata mandatory. Vendor-cloud API limits and terms apply if used.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::UserPrivate,
            capabilities: vec![SourceCapability::Stream, SourceCapability::Poll, SourceCapability::LocalAuth],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 38. User-owned smart infrastructure
        SourceFamily {
            id: 38,
            name: "User-Owned Smart Infrastructure".to_string(),
            description: "User-authorized energy use, HVAC, generator, battery, water leak and equipment fault status".to_string(),
            core_access_path: "Local MQTT/Home Assistant, documented device APIs and authorized vendor cloud integration".to_string(),
            latency_access_friction: "State-change subscriptions; least-privilege scopes; local-first. Do not connect to building systems without owner authorization.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::UserPrivate,
            capabilities: vec![SourceCapability::Stream, SourceCapability::Poll, SourceCapability::LocalAuth],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
        // 39. Phone-native sensors / owned cameras
        SourceFamily {
            id: 39,
            name: "Phone-Native Sensors / Owned Cameras".to_string(),
            description: "GNSS quality, IMU, barometer, magnetometer, ambient light, thermal/battery status, camera-derived environmental events".to_string(),
            core_access_path: "Android SensorManager, Location APIs, CameraX, AudioRecord and authorized RTSP/ONVIF devices".to_string(),
            latency_access_friction: "On-device callbacks and adaptive sampling; private frames/audio/precise sensor traces remain on-device by default. Permissions and hardware availability vary.".to_string(),
            license_status: LicenseStatus::OpenLicense,
            privacy_class: PrivacyClass::UserPrivate,
            capabilities: vec![SourceCapability::Stream, SourceCapability::Poll],
            fallback_sources: vec![],
            gate_g8_required: true,
        },
    ]
}

// ============================================================================
// Source Registry with Gate G8 Tracking
// ============================================================================

pub struct SourceRegistry {
    families: Vec<SourceFamily>,
    adapters: HashMap<String, Arc<dyn SourceAdapter>>,
    gate_g8_approvals: HashMap<String, GateG8Approval>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GateG8Approval {
    pub source_id: String,
    pub product_id: String,
    pub documentation_url: String,
    pub access_protocol: String,
    pub authentication: String,
    pub quotas: String,
    pub coverage: String,
    pub cadence: String,
    pub attribution: String,
    pub storage_redistribution_rights: String,
    pub commercial_use_status: String,
    pub privacy_class: PrivacyClass,
    pub retention: String,
    pub fallback: String,
    pub approved_by: String,
    pub approved_date: DateTime<Utc>,
}

impl SourceRegistry {
    pub fn new() -> Self {
        Self {
            families: all_source_families(),
            adapters: HashMap::new(),
            gate_g8_approvals: HashMap::new(),
        }
    }
    
    pub fn get_family(&self, id: u8) -> Option<&SourceFamily> {
        self.families.iter().find(|f| f.id == id)
    }
    
    pub fn get_enabled_families(&self) -> Vec<&SourceFamily> {
        self.families.iter()
            .filter(|f| self.gate_g8_approvals.contains_key(&f.id.to_string()))
            .collect()
    }
    
    pub fn register_adapter(&mut self, adapter: Arc<dyn SourceAdapter>) {
        self.adapters.insert(adapter.id().to_string(), adapter);
    }
    
    pub fn get_adapter(&self, source_id: &str) -> Option<Arc<dyn SourceAdapter>> {
        self.adapters.get(source_id).cloned()
    }
    
    pub fn approve_gate_g8(&mut self, approval: GateG8Approval) {
        self.gate_g8_approvals.insert(approval.source_id.clone(), approval);
    }
    
    pub fn is_gate_g8_approved(&self, source_id: &str) -> bool {
        self.gate_g8_approvals.contains_key(source_id)
    }
    
    pub fn get_gate_g8_approval(&self, source_id: &str) -> Option<&GateG8Approval> {
        self.gate_g8_approvals.get(source_id)
    }
    
    pub fn revoke_gate_g8(&mut self, source_id: &str) {
        self.gate_g8_approvals.remove(source_id);
    }
}

// ============================================================================
// Source Health Aggregator
// ============================================================================

pub struct SourceHealthAggregator {
    registry: Arc<SourceRegistry>,
    health_rx: broadcast::Receiver<SourceHealth>,
    current_health: Arc<Mutex<HashMap<String, SourceHealth>>>,
}

impl SourceHealthAggregator {
    pub fn new(registry: Arc<SourceRegistry>, health_rx: broadcast::Receiver<SourceHealth>) -> Self {
        Self {
            registry,
            health_rx,
            current_health: Arc::new(Mutex::new(HashMap::new())),
        }
    }
    
    pub async fn run(&mut self) {
        while let Ok(health) = self.health_rx.recv().await {
            self.current_health.lock().await.insert(health.source_id.clone(), health);
        }
    }
    
    pub async fn get_health(&self, source_id: &str) -> Option<SourceHealth> {
        self.current_health.lock().await.get(source_id).cloned()
    }
    
    pub async fn get_all_health(&self) -> Vec<SourceHealth> {
        self.current_health.lock().await.values().cloned().collect()
    }
    
    pub async fn get_layer_health(&self, layer_id: &str) -> Vec<SourceHealth> {
        // Map layer to sources
        self.current_health.lock().await
            .values()
            .filter(|h| self.source_belongs_to_layer(h, layer_id))
            .cloned()
            .collect()
    }
    
    fn source_belongs_to_layer(&self, health: &SourceHealth, layer_id: &str) -> bool {
        // Implementation would map source to layer
        true
    }
}