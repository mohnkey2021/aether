# AETHER — Android-Native Situational Awareness Platform

> **Version 2.1** — Integrated Global Intelligence Expansion  
> Lead Engineer Handoff · December 2026

## Overview

AETHER is the first Android-native platform that fuses:
- **(a)** A live, photorealistic global picture (Cesium Native globe)
- **(b)** The user's own cameras and phone sensors
- **(c)** An explainable, on-device Priority Engine
- Behind a voice interface that knows what is on screen

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                      Android Client                              │
├─────────────────────────────────────────────────────────────────┤
│  Sensors │ Perception │ Fusion │ Entity Store │ Priority Engine │
│  (Cam,   │  (Motion   │ (Kalman,│  (Room +      │ (Rules,        │
│   IMU,   │   Gate →   │  ByteTrack)  │  SQLCipher,  │  Baselines,   │
│   RTSP)  │  RF-DETR → │              │  Ring Buffer)│  Convergence) │
├─────────────────────────────────────────────────────────────────┤
│  Agent (LiteRT-LM + Tools) ◄──► Voice ◄──► UI (Compose + Globe) │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                    AETHER Aggregator (Rust)                      │
│  Normalize · Dedupe · License-tag · Cache · Delta Streams       │
│  PMTiles · History API (PostGIS + TimescaleDB)                  │
└─────────────────────────────────────────────────────────────────┘
```

## Module Structure

| Module | Purpose |
|--------|---------|
| `:app` | Composition root, navigation, DI |
| `:core:model` | Protobuf schemas (Observation, Entity, Track, Score, etc.) |
| `:core:common` | Time (bitemporal), Geo (H3), Result types |
| `:core:policy` | Privacy classes, License gates, Denylist lint |
| `:core:store` | Room + SQLCipher, 72h ring buffer, Vector index |
| `:data:sources` | SourceAdapter implementations (ADS-B, AIS, Weather, etc.) |
| `:data:sync` | Aggregator client, delta apply, offline packs |
| `:engine:fusion` | Kalman tracking, entity resolution |
| `:engine:priority` | Rules DSL, baselines, convergence, calibration, governance |
| `:engine:vision` | Camera pipeline, RF-DETR, ByteTrack/BoT-SORT, event builder |
| `:engine:agent` | Context packet, tool registry, LLM session, validators |
| `:engine:voice` | VAD, ASR, TTS, command grammar |
| `:render:globe` | Cesium Native JNI bridge, layer renderers |
| `:render:ar` | Sky Lens pose and overlay |
| `:sensors:phone` | IMU, GNSS raw, barometer, audio events |
| `:sensors:ipcam` | RTSP/ONVIF discovery and streams |
| `:plugins:sdk` | Public plugin API (P2) |
| `:tools:replay` | Record/replay of feeds and sensors |
| `:eval:bench` | AETHER-Bench runner |
| `:server/aggregator` | Rust backend (axum, tokio, NATS, PostGIS) |

## Key Features

### Signature Experiences (§3.3)
- **SX-1 Sky Lens**: AR aircraft/satellite identification
- **SX-2 Watch Zones & Briefing**: Morning top-3 changes with evidence
- **SX-3 Sky/Street Split View**: Globe + camera tile with detections
- **SX-4 Time Machine**: 72h on-device, 30d via aggregator
- **SX-5 Voice Command Center**: Scene-aware intents
- **SX-6 Cockpit/Follow Mode**: Public entities only
- **SX-7 Evidence Cards**: Full provenance on every alert
- **SX-8 Offline Packs**: Cached map, TLEs, baselines

### Priority Engine (§7)
- **L0 Context**: Watch zones, assets, user rules, quiet hours
- **L1 Rules**: Declarative DSL, compiles to typed AST
- **L2 Baselines**: Per H3 cell × hour-of-week × layer (median/MAD, EWMA, CUSUM)
- **L3 Convergence**: 3+ distinct signal types in 24h (World Monitor approach)
- **L4 Learned**: Trajectory anomaly (GRU/Transformer), AIS gap/rendezvous
- **L5 Fusion**: Calibrated gradient-boosted trees, isotonic calibration
- **L6 Governance**: ≤3 Elevated/day, hysteresis, dedupe, dual-signal Critical

### Privacy by Construction (§5.4, §8.3, §13.2)
- **PUBLIC**: Full features (quakes, fires, most aircraft)
- **PUBLIC_SENSITIVE**: Aggregate only, no follow/alerts keyed to entity
- **USER_PRIVATE**: On-device only, export by user action
- **PERSON_EPHEMERAL**: Session-scoped anonymous IDs, no embeddings, blurred thumbnails
- **Hard Exclusions**: Face recognition, plate reading, person tracking — absent from codebase

## Development Plan

### Phase 0: Foundation (Weeks 1-2)
- Gradle multi-module setup, CI, Protobuf schema v0
- Gate G1: Cesium Native Android arm64 spike
- License matrix (Gate G8) for 39 source families

### Phase 1: Core Data (Weeks 3-4)
- Room + SQLCipher, sqlite-vec (Gate G2)
- Replay harness, AIS/ADS-B adapters
- Globe renders first 5 layers

### Phase 2: Perception (Weeks 5-6)
- Camera pipeline: motion gate → RF-DETR → ByteTrack
- Thermal governor, battery soak (Gate G4)
- RTSP/ONVIF (Gate G6)

### Phase 3: Globe & Zones (Weeks 7-8)
- 5 live layers, bitemporal store, Watch Zone model
- Rules DSL v0, Gate G7 (Play pre-review)

### Phase 4: Priority Engine & Sky Lens (Weeks 9-10)
- Baselines, convergence, evidence cards
- Sky Lens v1 (ADS-B + cached TLEs)

### Phase 5: Rules, Voice, Offline (Weeks 11-12)
- Rules DSL v1 + visual builder
- Foreground service, offline packs
- Gate G10 (privacy pipeline scan)

### Phase 6: Voice & Agent (Weeks 13-14)
- Fast path (command grammar) + Agent path (FunctionGemma/Gemma 4 E2B)
- Typed tool catalog, prompt-injection defense

### Phase 7: Hardening & Beta (Weeks 15-16)
- Performance, battery, security, accessibility
- All LC thresholds on tier B
- Internal testing release

## Leadership Criteria (§2.5)

| ID | Criterion | Threshold (Tier B) |
|----|-----------|-------------------|
| LC-1 | Time-to-insight | <3s p95 source→map |
| LC-2 | Detection latency | <150ms p95/frame |
| LC-3 | Sky Lens accuracy | ±2° in ≥90% trials |
| LC-4 | Alert precision | ≥80% user-confirmed |
| LC-5 | Alert load | ≤3 Elevated/day median |
| LC-6 | Battery | <8%/hour typical |
| LC-7 | Offline usefulness | Core features work offline |
| LC-8 | Globe performance | ≥30fps 5 layers |
| LC-9 | Trust invariants | 100% provenance + license |
| LC-10 | Openness | Schema, SDK, Bench published |

## Getting Started

```bash
# Clone and build
git clone https://github.com/aether/aether.git
cd aether

# Build all modules
./gradlew assembleDebug

# Run tests
./gradlew testDebugUnitTest

# Run denylist check
./gradlew denylistCheck

# Gate G1: Cesium Native spike
cd render/globe && ./gradlew assembleDebug
```

## License

Apache-2.0 for core, schema, plugin SDK.  
All shipped components permissive-licensed only (§4, ADR-002).

## Verification Gates (§15)

Every technical unknown (◇) has a gate with fallback:
- **G1** Cesium Native → CesiumJS WebView → MapLibre 2D
- **G2** SQLCipher + sqlite-vec → BLOB brute-force
- **G3** RF-DETR LiteRT → YOLOX/RTMDet
- **G4** Thermal/battery soak → Lower rates, smaller model
- **G5** Sky Lens ±2° → Fusion-only with wider uncertainty
- **G6** RTSP/ONVIF → libVLC/FFmpeg pipeline
- **G7** Play/scale → Adjust features, shard by H3
- **G8** Licenses → Disable adapter, use fallback
- **G9** Voice tiers → Command grammar only
- **G10** Privacy pipeline → Disable thumbnails until fixed

---

*Built with ♠ for situational awareness that respects privacy and earns trust.*