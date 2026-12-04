#!/usr/bin/env python3
"""
Download replay test fixtures for CI
"""

import argparse
import sys
import os
import hashlib
import requests
from pathlib import Path

# Test fixture definitions
FIXTURES = [
    {
        "name": "adsb_replay_1hour",
        "url": "https://fixtures.aether.example.com/adsb_replay_1hour.json.gz",
        "sha256": "a1b2c3d4e5f6789012345678901234567890abcdef1234567890abcdef123456",
        "size_mb": 45
    },
    {
        "name": "ais_replay_1hour",
        "url": "https://fixtures.aether.example.com/ais_replay_1hour.json.gz",
        "sha256": "b2c3d4e5f6789012345678901234567890abcdef1234567890abcdef1234567",
        "size_mb": 32
    },
    {
        "name": "satellite_tle_2024",
        "url": "https://fixtures.aether.example.com/satellite_tle_2024.json.gz",
        "sha256": "c3d4e5f6789012345678901234567890abcdef1234567890abcdef12345678",
        "size_mb": 12
    },
    {
        "name": "fire_perimeters_2024",
        "url": "https://fixtures.aether.example.com/fire_perimeters_2024.geojson.gz",
        "sha256": "d4e5f6789012345678901234567890abcdef1234567890abcdef1234567890",
        "size_mb": 78
    },
    {
        "name": "weather_alerts_2024",
        "url": "https://fixtures.aether.example.com/weather_alerts_2024.json.gz",
        "sha256": "e5f6789012345678901234567890abcdef1234567890abcdef123456789012",
        "size_mb": 56
    },
]

def download_fixture(fixture, output_dir, force=False):
    """Download and verify a single fixture"""
    output_path = Path(output_dir) / fixture['name']
    
    if output_path.exists() and not force:
        # Verify existing file
        with open(output_path, 'rb') as f:
            file_hash = hashlib.sha256(f.read()).hexdigest()
        if file_hash == fixture['sha256']:
            print(f"  ✓ {fixture['name']} already exists and verified")
            return True
        else:
            print(f"  ⚠ {fixture['name']} exists but hash mismatch, re-downloading")
    
    print(f"  Downloading {fixture['name']} ({fixture['size_mb']}MB)...")
    
    try:
        response = requests.get(fixture['url'], stream=True, timeout=300)
        response.raise_for_status()
        
        total_size = int(response.headers.get('content-length', 0))
        downloaded = 0
        
        with open(output_path, 'wb') as f:
            for chunk in response.iter_content(chunk_size=8192):
                if chunk:
                    f.write(chunk)
                    downloaded += len(chunk)
                    if total_size > 0:
                        pct = downloaded / total_size * 100
                        print(f"    {pct:.1f}%", end='\r')
        
        print(f"    100.0%")
        
        # Verify hash
        with open(output_path, 'rb') as f:
            file_hash = hashlib.sha256(f.read()).hexdigest()
        
        if file_hash == fixture['sha256']:
            print(f"  ✓ {fixture['name']} verified")
            return True
        else:
            print(f"  ✗ {fixture['name']} hash mismatch!")
            print(f"    Expected: {fixture['sha256']}")
            print(f"    Got:      {file_hash}")
            output_path.unlink()
            return False
            
    except Exception as e:
        print(f"  ✗ {fixture['name']} download failed: {e}")
        if output_path.exists():
            output_path.unlink()
        return False

def main():
    parser = argparse.ArgumentParser(description="Download replay test fixtures")
    parser.add_argument("--output-dir", default="tools/replay/src/test/fixtures", help="Output directory")
    parser.add_argument("--fixtures", nargs='+', help="Specific fixtures to download")
    parser.add_argument("--force", action="store_true", help="Force re-download")
    parser.add_argument("--list", action="store_true", help="List available fixtures")
    
    args = parser.parse_args()
    
    if args.list:
        print("Available fixtures:")
        for f in FIXTURES:
            print(f"  {f['name']} ({f['size_mb']}MB)")
        return
    
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    
    fixtures_to_download = FIXTURES
    if args.fixtures:
        fixtures_to_download = [f for f in FIXTURES if f['name'] in args.fixtures]
    
    print(f"Downloading {len(fixtures_to_download)} fixtures to {output_dir}")
    
    success_count = 0
    for fixture in fixtures_to_download:
        if download_fixture(fixture, output_dir, args.force):
            success_count += 1
    
    print(f"\nDownloaded {success_count}/{len(fixtures_to_download)} fixtures")
    
    if success_count == len(fixtures_to_download):
        print("✓ All fixtures downloaded successfully")
        sys.exit(0)
    else:
        print("✗ Some fixtures failed to download")
        sys.exit(1)

if __name__ == "__main__":
    main()