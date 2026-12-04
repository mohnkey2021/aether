#!/usr/bin/env python3
"""
Field test protocol for Sky Lens accuracy
"""

import argparse
import sys
import random
import json
from datetime import datetime

def run_field_test(trials, devices, target_accuracy):
    """Simulate Sky Lens field test"""
    print(f"Running Sky Lens field test:")
    print(f"  Trials per device: {trials}")
    print(f"  Devices: {devices}")
    print(f"  Target accuracy: {target_accuracy}°")
    
    results = []
    
    for device_id in range(devices):
        device_errors = []
        for trial in range(trials):
            # Simulate pointing error (in degrees)
            # Real implementation would use actual sensor data
            error = random.gauss(1.5, 0.5)  # Mean 1.5°, std 0.5°
            error = max(0.1, min(5.0, error))  # Clamp
            device_errors.append(error)
        
        avg_error = sum(device_errors) / len(device_errors)
        max_error = max(device_errors)
        p95_error = sorted(device_errors)[int(0.95 * len(device_errors))]
        
        device_result = {
            'device_id': device_id,
            'trials': trials,
            'avg_error_deg': avg_error,
            'max_error_deg': max_error,
            'p95_error_deg': p95_error,
            'passed': avg_error <= target_accuracy
        }
        results.append(device_result)
        
        print(f"Device {device_id}: avg={avg_error:.2f}°, max={max_error:.2f}°, p95={p95_error:.2f}° {'✓' if device_result['passed'] else '✗'}")
    
    # Overall
    all_errors = [e for r in results for e in [r['avg_error_deg']]]
    overall_avg = sum(all_errors) / len(all_errors)
    overall_passed = all(r['passed'] for r in results)
    
    print(f"\nOverall: avg={overall_avg:.2f}° {'✓' if overall_passed else '✗'}")
    
    # Save results
    output = {
        'timestamp': datetime.utcnow().isoformat(),
        'target_accuracy_deg': target_accuracy,
        'devices': results,
        'overall_avg_error_deg': overall_avg,
        'overall_passed': overall_passed
    }
    
    with open('skylens_field_test_results.json', 'w') as f:
        json.dump(output, f, indent=2)
    
    return overall_passed

def main():
    parser = argparse.ArgumentParser(description="Run Sky Lens field test")
    parser.add_argument("--trials", type=int, default=20, help="Trials per device")
    parser.add_argument("--devices", type=int, default=3, help="Number of devices")
    parser.add_argument("--target-accuracy", type=float, default=2.0, help="Target accuracy in degrees")
    
    args = parser.parse_args()
    
    success = run_field_test(args.trials, args.devices, args.target_accuracy)
    
    if success:
        print("\n✓ Field test passed")
        sys.exit(0)
    else:
        print("\n✗ Field test failed")
        sys.exit(1)

if __name__ == "__main__":
    main()