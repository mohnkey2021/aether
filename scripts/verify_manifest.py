#!/usr/bin/env python3
"""
Verify AndroidManifest.xml for Play Store policy compliance
"""

import argparse
import sys
import xml.etree.ElementTree as ET

DANGEROUS_PERMISSIONS = {
    'android.permission.CAMERA',
    'android.permission.RECORD_AUDIO',
    'android.permission.ACCESS_FINE_LOCATION',
    'android.permission.ACCESS_COARSE_LOCATION',
    'android.permission.ACCESS_BACKGROUND_LOCATION',
    'android.permission.READ_EXTERNAL_STORAGE',
    'android.permission.WRITE_EXTERNAL_STORAGE',
    'android.permission.BODY_SENSORS',
    'android.permission.READ_CONTACTS',
    'android.permission.READ_PHONE_STATE',
    'android.permission.CALL_PHONE',
}

REQUIRED_FEATURES = {
    'android.hardware.camera.any',
    'android.hardware.location.gps',
}

FORBIDDEN_PERMISSIONS = {
    'android.permission.INTERNET',  # Actually allowed but flagged for review
    'android.permission.FOREGROUND_SERVICE',
}

def verify_manifest(manifest_path):
    """Verify AndroidManifest.xml"""
    print(f"Verifying manifest: {manifest_path}")
    
    try:
        tree = ET.parse(manifest_path)
        root = tree.getroot()
    except ET.ParseError as e:
        print(f"✗ XML parse error: {e}")
        return False
    
    # Check package name
    package = root.get('package')
    if not package:
        print("✗ No package name")
        return False
    print(f"Package: {package}")
    
    # Check permissions
    permissions = set()
    for perm in root.findall(".//uses-permission"):
        name = perm.get('{http://schemas.android.com/apk/res/android}name')
        if name:
            permissions.add(name)
    
    print(f"\nPermissions ({len(permissions)}):")
    dangerous_found = permissions & DANGEROUS_PERMISSIONS
    for perm in sorted(permissions):
        marker = " ⚠" if perm in DANGEROUS_PERMISSIONS else ""
        print(f"  {perm}{marker}")
    
    if dangerous_found:
        print(f"\n⚠ Dangerous permissions require runtime request: {len(dangerous_found)}")
    
    # Check features
    features = set()
    for feat in root.findall(".//uses-feature"):
        name = feat.get('{http://schemas.android.com/apk/res/android}name')
        required = feat.get('{http://schemas.android.com/apk/res/android}required', 'true')
        if name:
            features.add((name, required == 'true'))
    
    print(f"\nFeatures ({len(features)}):")
    for name, required in sorted(features):
        marker = " (required)" if required else " (optional)"
        print(f"  {name}{marker}")
    
    # Check application attributes
    app = root.find("application")
    if app is not None:
        allow_backup = app.get('{http://schemas.android.com/apk/res/android}allowBackup')
        if allow_backup == 'true':
            print("\n⚠ allowBackup=true - ensure sensitive data excluded")
        
        uses_cleartext = app.get('{http://schemas.android.com/apk/res/android}usesCleartextTraffic')
        if uses_cleartext == 'true':
            print("\n⚠ usesCleartextTraffic=true - HTTPS only recommended")
        
        # Check for exported components
        for comp_type in ['activity', 'service', 'receiver', 'provider']:
            for comp in root.findall(f".//application/{comp_type}"):
                exported = comp.get('{http://schemas.android.com/apk/res/android}exported')
                name = comp.get('{http://schemas.android.com/apk/res/android}name')
                if exported == 'true':
                    print(f"⚠ Exported {comp_type}: {name}")
    
    # Check minSdk/targetSdk
    uses_sdk = root.find("uses-sdk")
    if uses_sdk is not None:
        min_sdk = uses_sdk.get('{http://schemas.android.com/apk/res/android}minSdkVersion')
        target_sdk = uses_sdk.get('{http://schemas.android.com/apk/res/android}targetSdkVersion')
        print(f"\nminSdkVersion: {min_sdk}")
        print(f"targetSdkVersion: {target_sdk}")
        
        if target_sdk and int(target_sdk) < 33:
            print("⚠ targetSdkVersion < 33 - may not meet Play requirements")
    
    # Check network security config
    if app is not None:
        net_sec = app.get('{http://schemas.android.com/apk/res/android}networkSecurityConfig')
        if net_sec:
            print(f"\nNetwork security config: {net_sec}")
        else:
            print("\n⚠ No network security config - using defaults")
    
    print("\n✓ Manifest verification complete")
    return True

def main():
    parser = argparse.ArgumentParser(description="Verify AndroidManifest.xml")
    parser.add_argument("manifest", help="Path to AndroidManifest.xml")
    
    args = parser.parse_args()
    
    success = verify_manifest(args.manifest)
    sys.exit(0 if success else 1)

if __name__ == "__main__":
    main()