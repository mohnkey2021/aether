#!/usr/bin/env python3
"""
Scan for persisted embeddings in vision engine build outputs
Privacy requirement: No face/body embeddings should be persisted to disk
"""

import argparse
import sys
import os
import json
from pathlib import Path

# Patterns that indicate persisted embeddings
EMBEDDING_PATTERNS = [
    b'embedding',
    b'face_embedding',
    b'body_embedding',
    b'feature_vector',
    b'latent_vector',
    b'face_descriptor',
    b'person_reid',
    b'reid_feature',
]

# File extensions to scan
SCAN_EXTENSIONS = ['.tflite', '.onnx', '.bin', '.dat', '.npy', '.npz', '.json', '.pb']

def scan_file(filepath):
    """Scan single file for embedding patterns"""
    try:
        with open(filepath, 'rb') as f:
            content = f.read()
        
        matches = []
        for pattern in EMBEDDING_PATTERNS:
            if pattern in content.lower():
                matches.append(pattern.decode('utf-8', errors='ignore'))
        
        return matches
    except Exception as e:
        return [f"ERROR: {e}"]

def scan_directory(directory):
    """Recursively scan directory for embedding patterns"""
    results = {}
    
    for ext in SCAN_EXTENSIONS:
        for filepath in Path(directory).rglob(f'*{ext}'):
            if filepath.is_file():
                matches = scan_file(filepath)
                if matches:
                    rel_path = filepath.relative_to(directory)
                    results[str(rel_path)] = matches
    
    return results

def main():
    parser = argparse.ArgumentParser(description="Scan for persisted embeddings")
    parser.add_argument("directory", help="Directory to scan")
    parser.add_argument("--output", help="Output JSON file")
    parser.add_argument("--fail-on-found", action="store_true", help="Exit with error if embeddings found")
    
    args = parser.parse_args()
    
    print(f"Scanning for persisted embeddings in: {args.directory}")
    
    if not os.path.exists(args.directory):
        print(f"✗ Directory not found: {args.directory}")
        sys.exit(1)
    
    results = scan_directory(args.directory)
    
    if results:
        print(f"\n✗ Found {len(results)} files with potential embedding patterns:")
        for filepath, matches in results.items():
            print(f"  {filepath}: {matches}")
        
        if args.output:
            with open(args.output, 'w') as f:
                json.dump(results, f, indent=2)
        
        if args.fail_on_found:
            sys.exit(1)
    else:
        print("\n✓ No persisted embeddings found")
        if args.output:
            with open(args.output, 'w') as f:
                json.dump({}, f)
        sys.exit(0)

if __name__ == "__main__":
    main()