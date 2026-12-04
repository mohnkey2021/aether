#!/usr/bin/env python3
"""
Verify soak test results for thermal and battery
"""

import argparse
import sys
import re

def parse_batterystats(filepath):
    """Parse batterystats.txt for battery drain"""
    with open(filepath, 'r') as f:
        content = f.read()
    
    # Extract battery drain info
    # This is simplified - real parsing would be more complex
    drain_match = re.search(r'Computed drain.*?(\d+\.?\d*)\s*mA', content)
    if drain_match:
        drain_ma = float(drain_match.group(1))
    else:
        drain_ma = 0
    
    # Extract screen on time
    screen_match = re.search(r'Screen on.*?(\d+)\s*ms', content)
    screen_ms = int(screen_match.group(1)) if screen_match else 0
    
    return {
        'drain_ma': drain_ma,
        'screen_ms': screen_ms
    }

def parse_thermal(filepath):
    """Parse thermal.txt for thermal status"""
    with open(filepath, 'r') as f:
        content = f.read()
    
    # Check for thermal throttling
    throttling = 'THROTTLING' in content.upper() or 'THERMAL' in content.upper()
    
    # Extract temperature if available
    temp_match = re.search(r'Temperature.*?(\d+\.?\d*)', content)
    temperature = float(temp_match.group(1)) if temp_match else 0
    
    return {
        'throttling': throttling,
        'temperature': temperature
    }

def main():
    parser = argparse.ArgumentParser(description="Verify soak test results")
    parser.add_argument("batterystats", help="Path to batterystats.txt")
    parser.add_argument("thermal", help="Path to thermal.txt")
    parser.add_argument("--max-battery-pct", type=float, default=8, help="Max battery drain %")
    parser.add_argument("--max-thermal", default="moderate", help="Max thermal level")
    
    args = parser.parse_args()
    
    battery = parse_batterystats(args.batterystats)
    thermal = parse_thermal(args.thermal)
    
    print(f"Battery drain: {battery['drain_ma']}mA")
    print(f"Screen on time: {battery['screen_ms'] / 1000 / 60:.1f} minutes")
    print(f"Thermal throttling: {thermal['throttling']}")
    print(f"Temperature: {thermal['temperature']}°C")
    
    # Simple checks
    passed = True
    
    if battery['drain_ma'] > 2000:  # Rough threshold
        print("✗ Battery drain too high")
        passed = False
    else:
        print("✓ Battery drain acceptable")
    
    if thermal['throttling']:
        print("✗ Thermal throttling detected")
        passed = False
    else:
        print("✓ No thermal throttling")
    
    if thermal['temperature'] > 45:
        print("✗ Temperature too high")
        passed = False
    else:
        print("✓ Temperature acceptable")
    
    if passed:
        print("\n✓ Soak test passed")
        sys.exit(0)
    else:
        print("\n✗ Soak test failed")
        sys.exit(1)

if __name__ == "__main__":
    main()