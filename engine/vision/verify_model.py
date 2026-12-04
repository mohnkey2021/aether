#!/usr/bin/env python3
"""
Model Verification Script for AETHER Vision Engine
Verifies TFLite/LiteRT model size and latency targets
"""

import argparse
import numpy as np
import onnxruntime as ort
import os
import sys
import time

def verify_tflite_model(model_path, target_latency_ms=150, target_size_mb=50, num_runs=100):
    """Verify TFLite model latency and size"""
    print(f"Verifying TFLite model: {model_path}")
    
    if not os.path.exists(model_path):
        print(f"✗ Model not found: {model_path}")
        return False
    
    # Check size
    size_mb = os.path.getsize(model_path) / (1024 * 1024)
    print(f"Model size: {size_mb:.2f}MB (target: {target_size_mb}MB)")
    size_ok = size_mb <= target_size_mb
    
    if not size_ok:
        print(f"✗ Size exceeds target")
    
    # Try to load with ONNX Runtime (for .onnx) or TFLite interpreter
    latency_ok = False
    
    if model_path.endswith('.tflite'):
        try:
            import tensorflow as tf
            interpreter = tf.lite.Interpreter(model_path=model_path)
            interpreter.allocate_tensors()
            
            input_details = interpreter.get_input_details()
            output_details = interpreter.get_output_details()
            
            # Create dummy input
            input_shape = input_details[0]['shape']
            input_data = np.random.randn(*input_shape).astype(np.float32)
            
            # Warmup
            for _ in range(10):
                interpreter.set_tensor(input_details[0]['index'], input_data)
                interpreter.invoke()
            
            # Benchmark
            latencies = []
            for _ in range(num_runs):
                start = time.perf_counter()
                interpreter.set_tensor(input_details[0]['index'], input_data)
                interpreter.invoke()
                end = time.perf_counter()
                latencies.append((end - start) * 1000)
            
            avg_latency = np.mean(latencies)
            p99_latency = np.percentile(latencies, 99)
            
            print(f"Average latency: {avg_latency:.2f}ms")
            print(f"P99 latency: {p99_latency:.2f}ms")
            print(f"Target: {target_latency_ms}ms")
            
            latency_ok = avg_latency <= target_latency_ms
            
        except Exception as e:
            print(f"TFLite verification failed: {e}")
            latency_ok = False
            
    elif model_path.endswith('.onnx'):
        try:
            # Use ONNX Runtime
            session = ort.InferenceSession(model_path)
            input_name = session.get_inputs()[0].name
            input_shape = session.get_inputs()[0].shape
            input_shape = [1 if s is None or s <= 0 else s for s in input_shape]
            input_data = np.random.randn(*input_shape).astype(np.float32)
            
            # Warmup
            for _ in range(10):
                session.run(None, {input_name: input_data})
            
            # Benchmark
            latencies = []
            for _ in range(num_runs):
                start = time.perf_counter()
                session.run(None, {input_name: input_data})
                end = time.perf_counter()
                latencies.append((end - start) * 1000)
            
            avg_latency = np.mean(latencies)
            p99_latency = np.percentile(latencies, 99)
            
            print(f"Average latency: {avg_latency:.2f}ms")
            print(f"P99 latency: {p99_latency:.2f}ms")
            print(f"Target: {target_latency_ms}ms")
            
            latency_ok = avg_latency <= target_latency_ms
            
        except Exception as e:
            print(f"ONNX verification failed: {e}")
            latency_ok = False
    else:
        print(f"Unknown model format: {model_path}")
        return False
    
    if latency_ok:
        print("✓ Latency target met")
    else:
        print("✗ Latency target NOT met")
    
    return size_ok and latency_ok

def main():
    parser = argparse.ArgumentParser(description="Verify model latency and size")
    parser.add_argument("--model", required=True, help="Path to model file (.tflite or .onnx)")
    parser.add_argument("--target-latency-ms", type=int, default=150, help="Target latency in ms")
    parser.add_argument("--target-size-mb", type=int, default=50, help="Target size in MB")
    parser.add_argument("--num-runs", type=int, default=100, help="Number of benchmark runs")
    
    args = parser.parse_args()
    
    success = verify_tflite_model(
        args.model,
        args.target_latency_ms,
        args.target_size_mb,
        args.num_runs
    )
    
    if success:
        print("\n✓ All verification checks passed")
        sys.exit(0)
    else:
        print("\n✗ Verification failed")
        sys.exit(1)

if __name__ == "__main__":
    main()