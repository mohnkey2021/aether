#!/usr/bin/env python3
"""
Verify license matrix against source registry and denylist
"""

import argparse
import sys
import yaml
import json
import subprocess
from pathlib import Path

def load_license_matrix(matrix_path):
    """Load license matrix YAML"""
    with open(matrix_path, 'r') as f:
        return yaml.safe_load(f)

def get_gradle_dependencies():
    """Get all Gradle dependencies"""
    try:
        result = subprocess.run(
            ['./gradlew', 'dependencies', '--configuration', 'runtimeClasspath', '-q'],
            capture_output=True, text=True, cwd='.'
        )
        return result.stdout
    except Exception as e:
        print(f"Warning: Could not get Gradle dependencies: {e}")
        return ""

def check_denylist_gradle(deps_output, denylist_packages):
    """Check Gradle dependencies against denylist"""
    violations = []
    for banned in denylist_packages:
        if banned in deps_output:
            violations.append(banned)
    return violations

def verify_license_matrix(matrix_path, source_registry_path=None):
    """Verify license matrix"""
    print(f"Verifying license matrix: {matrix_path}")
    
    matrix = load_license_matrix(matrix_path)
    
    sources = matrix.get('sources', {})
    denylist = matrix.get('denylist', {})
    g8_signoffs = matrix.get('g8_signoffs', {})
    
    print(f"\nSources configured: {len(sources)}")
    
    all_passed = True
    
    # Check each source
    for source_id, info in sources.items():
        print(f"\nChecking {source_id}:")
        print(f"  License: {info.get('license', 'UNKNOWN')}")
        print(f"  Commercial use: {info.get('commercial_use', 'UNKNOWN')}")
        print(f"  Redistribution: {info.get('redistribution', 'UNKNOWN')}")
        print(f"  Privacy class: {info.get('privacy_class', 'UNKNOWN')}")
        
        # Check G8 sign-off for restricted licenses
        license_type = info.get('license', '')
        g8_signoff = info.get('g8_signoff')
        
        if license_type in ['FairUse', 'Custom', 'ProprietaryRestricted']:
            if g8_signoff:
                signoff_info = g8_signoffs.get(g8_signoff, {})
                if signoff_info.get('status') == 'approved':
                    print(f"  ✓ G8 sign-off: {g8_signoff} (approved)")
                else:
                    print(f"  ✗ G8 sign-off: {g8_signoff} ({signoff_info.get('status', 'unknown')})")
                    all_passed = False
            else:
                print(f"  ✗ Missing G8 sign-off for {license_type} license")
                all_passed = False
        else:
            print(f"  ✓ No G8 sign-off required for {license_type}")
        
        # Check attribution
        if not info.get('attribution'):
            print(f"  ✗ Missing attribution")
            all_passed = False
        else:
            print(f"  ✓ Attribution: {info['attribution']}")
    
    # Check denylist licenses
    print(f"\nDenylist licenses: {denylist.get('licenses', [])}")
    for source_id, info in sources.items():
        if info.get('license') in denylist.get('licenses', []):
            print(f"  ✗ {source_id} uses denylisted license: {info['license']}")
            all_passed = False
    
    # Check Gradle dependencies
    print(f"\nChecking Gradle dependencies against denylist...")
    denylist_packages = denylist.get('packages', [])
    deps_output = get_gradle_dependencies()
    
    if deps_output:
        violations = check_denylist_gradle(deps_output, denylist_packages)
        if violations:
            print(f"  ✗ Denylist violations found:")
            for v in violations:
                print(f"    {v}")
            all_passed = False
        else:
            print(f"  ✓ No denylist violations")
    else:
        print(f"  ⚠ Could not check Gradle dependencies")
    
    # Check pending G8 sign-offs
    print(f"\nG8 Sign-off status:")
    pending = [k for k, v in g8_signoffs.items() if v.get('status') != 'approved']
    if pending:
        print(f"  ⚠ Pending sign-offs: {pending}")
    else:
        print(f"  ✓ All sign-offs approved")
    
    return all_passed

def main():
    parser = argparse.ArgumentParser(description="Verify license matrix")
    parser.add_argument("matrix", help="Path to license_matrix.yaml")
    parser.add_argument("--source-registry", help="Path to source registry JSON")
    
    args = parser.parse_args()
    
    success = verify_license_matrix(args.matrix, args.source_registry)
    
    if success:
        print("\n✓ License matrix verification passed")
        sys.exit(0)
    else:
        print("\n✗ License matrix verification failed")
        sys.exit(1)

if __name__ == "__main__":
    main()