#!/usr/bin/env python3
"""
Verify data safety form against manifest permissions
"""

import argparse
import sys
import json
import xml.etree.ElementTree as ET

PERMISSION_TO_DATA_TYPE = {
    'android.permission.CAMERA': 'camera',
    'android.permission.RECORD_AUDIO': 'microphone',
    'android.permission.ACCESS_FINE_LOCATION': 'location',
    'android.permission.ACCESS_COARSE_LOCATION': 'location',
    'android.permission.ACCESS_BACKGROUND_LOCATION': 'location',
    'android.permission.READ_EXTERNAL_STORAGE': 'files',
    'android.permission.WRITE_EXTERNAL_STORAGE': 'files',
    'android.permission.BODY_SENSORS': 'health',
    'android.permission.READ_CONTACTS': 'contacts',
    'android.permission.READ_PHONE_STATE': 'device_ids',
    'android.permission.CALL_PHONE': 'phone',
}

def load_data_safety(form_path):
    """Load data safety form"""
    with open(form_path, 'r') as f:
        return json.load(f)

def get_manifest_permissions(manifest_path):
    """Extract permissions from manifest"""
    tree = ET.parse(manifest_path)
    root = tree.getroot()
    permissions = set()
    for perm in root.findall(".//uses-permission"):
        name = perm.get('{http://schemas.android.com/apk/res/android}name')
        if name:
            permissions.add(name)
    return permissions

def verify_data_safety(form_path, manifest_path):
    """Verify data safety form matches manifest"""
    print(f"Verifying data safety form: {form_path}")
    print(f"Against manifest: {manifest_path}")
    
    form = load_data_safety(form_path)
    manifest_perms = get_manifest_permissions(manifest_path)
    
    print(f"\nManifest permissions: {len(manifest_perms)}")
    for perm in sorted(manifest_perms):
        print(f"  {perm}")
    
    # Get declared data types from form
    declared_data_types = set()
    for item in form.get('data_collected', []):
        declared_data_types.add(item['type'])
        for dt in item.get('data_types', []):
            declared_data_types.add(dt)
    
    print(f"\nDeclared data types: {len(declared_data_types)}")
    for dt in sorted(declared_data_types):
        print(f"  {dt}")
    
    # Check each manifest permission has corresponding data type declaration
    missing_declarations = []
    for perm in manifest_perms:
        if perm in PERMISSION_TO_DATA_TYPE:
            data_type = PERMISSION_TO_DATA_TYPE[perm]
            if data_type not in declared_data_types:
                missing_declarations.append((perm, data_type))
    
    if missing_declarations:
        print("\n✗ Missing data safety declarations:")
        for perm, data_type in missing_declarations:
            print(f"  {perm} -> {data_type}")
        return False
    else:
        print("\n✓ All permissions have data safety declarations")
    
    # Check for undeclared data types (permissions not in manifest but declared)
    # This is informational
    undeclared = []
    for dt in declared_data_types:
        found = False
        for perm, mapped_dt in PERMISSION_TO_DATA_TYPE.items():
            if mapped_dt == dt and perm in manifest_perms:
                found = True
                break
        if not found and dt not in ['analytics', 'app_performance']:
            undeclared.append(dt)
    
    if undeclared:
        print("\n⚠ Declared data types without corresponding permissions:")
        for dt in undeclared:
            print(f"  {dt}")
    
    # Verify required fields
    required_fields = ['app_info', 'data_collected', 'privacy_policy_url', 'contact_email']
    for field in required_fields:
        if field not in form:
            print(f"\n✗ Missing required field: {field}")
            return False
    
    # Verify each data_collected item has required fields
    for i, item in enumerate(form.get('data_collected', [])):
        required = ['type', 'data_types', 'purpose', 'description', 'optional', 
                   'shared_with_third_parties', 'encrypted_in_transit', 'encrypted_at_rest',
                   'user_can_delete', 'retention_period']
        for field in required:
            if field not in item:
                print(f"\n✗ data_collected[{i}] missing field: {field}")
                return False
    
    print("\n✓ Data safety form verification complete")
    return True

def main():
    parser = argparse.ArgumentParser(description="Verify data safety form")
    parser.add_argument("form", help="Path to data_safety_form.json")
    parser.add_argument("manifest", help="Path to AndroidManifest.xml")
    
    args = parser.parse_args()
    
    success = verify_data_safety(args.form, args.manifest)
    sys.exit(0 if success else 1)

if __name__ == "__main__":
    main()