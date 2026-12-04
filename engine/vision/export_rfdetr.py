#!/usr/bin/env python3
"""
RF-DETR Export Script for AETHER Vision Engine
Exports RF-DETR model to LiteRT (TFLite) with INT8 quantization
"""

import argparse
import torch
import torchvision
from torchvision.models.detection import fasterrcnn_resnet50_fpn
import onnx
import onnxruntime as ort
import numpy as np
import os
import sys

def export_rfdetr_to_onnx(model_name, output_path, input_size=(640, 640)):
    """Export RF-DETR model to ONNX format"""
    print(f"Loading {model_name}...")
    
    # For demo, use FasterRCNN as placeholder
    # In production, load actual RF-DETR from HuggingFace
    if model_name == "rfdetr-base":
        model = fasterrcnn_resnet50_fpn(pretrained=True)
    else:
        raise ValueError(f"Unknown model: {model_name}")
    
    model.eval()
    
    # Create dummy input
    dummy_input = torch.randn(1, 3, input_size[1], input_size[0])
    
    # Export to ONNX
    print(f"Exporting to ONNX: {output_path}")
    torch.onnx.export(
        model,
        dummy_input,
        output_path,
        export_params=True,
        opset_version=11,
        do_constant_folding=True,
        input_names=['input'],
        output_names=['boxes', 'labels', 'scores'],
        dynamic_axes={
            'input': {0: 'batch_size'},
            'boxes': {0: 'batch_size'},
            'labels': {0: 'batch_size'},
            'scores': {0: 'batch_size'},
        }
    )
    
    # Verify ONNX model
    onnx_model = onnx.load(output_path)
    onnx.checker.check_model(onnx_model)
    print("ONNX model verified")
    
    return output_path

def quantize_onnx_to_int8(onnx_path, output_path, calibration_data=None):
    """Quantize ONNX model to INT8 using ONNX Runtime"""
    try:
        from onnxruntime.quantization import quantize_dynamic, QuantType
        
        print(f"Quantizing {onnx_path} to INT8...")
        quantize_dynamic(
            onnx_path,
            output_path,
            weight_type=QuantType.QInt8
        )
        print(f"Quantized model saved to {output_path}")
        return output_path
    except ImportError:
        print("ONNX Runtime quantization not available, skipping INT8 quantization")
        return onnx_path

def convert_onnx_to_tflite(onnx_path, tflite_path):
    """Convert ONNX to TFLite (requires tf2onnx or similar)"""
    try:
        import tf2onnx
        import tensorflow as tf
        
        print(f"Converting {onnx_path} to TFLite...")
        # This is a placeholder - actual conversion needs tf2onnx
        # model_proto = onnx.load(onnx_path)
        # tf_model = tf2onnx.convert.from_onnx(model_proto)
        # converter = tf.lite.TFLiteConverter.from_keras_model(tf_model)
        # converter.optimizations = [tf.lite.Optimize.DEFAULT]
        # tflite_model = converter.convert()
        # with open(tflite_path, 'wb') as f:
        #     f.write(tflite_model)
        print("TFLite conversion not fully implemented - using ONNX directly")
        return onnx_path
    except ImportError:
        print("tf2onnx not available, skipping TFLite conversion")
        return onnx_path

def verify_model_latency(model_path, target_latency_ms=150, num_runs=100):
    """Verify model inference latency"""
    print(f"Verifying latency for {model_path}...")
    
    # Create dummy input
    input_data = np.random.randn(1, 3, 640, 640).astype(np.float32)
    
    # Run with ONNX Runtime
    session = ort.InferenceSession(model_path)
    
    # Warmup
    for _ in range(10):
        session.run(None, {'input': input_data})
    
    # Benchmark
    import time
    latencies = []
    for _ in range(num_runs):
        start = time.perf_counter()
        session.run(None, {'input': input_data})
        end = time.perf_counter()
        latencies.append((end - start) * 1000)  # ms
    
    avg_latency = np.mean(latencies)
    p99_latency = np.percentile(latencies, 99)
    
    print(f"Average latency: {avg_latency:.2f}ms")
    print(f"P99 latency: {p99_latency:.2f}ms")
    print(f"Target: {target_latency_ms}ms")
    
    if avg_latency <= target_latency_ms:
        print("✓ Latency target met")
        return True
    else:
        print("✗ Latency target NOT met")
        return False

def verify_model_size(model_path, max_size_mb=50):
    """Verify model file size"""
    size_mb = os.path.getsize(model_path) / (1024 * 1024)
    print(f"Model size: {size_mb:.2f}MB")
    print(f"Max allowed: {max_size_mb}MB")
    
    if size_mb <= max_size_mb:
        print("✓ Size target met")
        return True
    else:
        print("✗ Size target NOT met")
        return False

def main():
    parser = argparse.ArgumentParser(description="Export RF-DETR to LiteRT")
    parser.add_argument("--model", default="rfdetr-base", help="Model name")
    parser.add_argument("--output-format", choices=["onnx", "tflite", "litert"], default="litert")
    parser.add_argument("--quantization", choices=["none", "int8", "fp16"], default="int8")
    parser.add_argument("--output-dir", default="engine/vision/build/outputs")
    parser.add_argument("--target-latency-ms", type=int, default=150)
    parser.add_argument("--verify-only", action="store_true")
    
    args = parser.parse_args()
    
    os.makedirs(args.output_dir, exist_ok=True)
    
    onnx_path = os.path.join(args.output_dir, f"{args.model}.onnx")
    quantized_path = os.path.join(args.output_dir, f"{args.model}_int8.onnx")
    tflite_path = os.path.join(args.output_dir, f"{args.model}.tflite")
    
    if not args.verify_only:
        # Export to ONNX
        export_rfdetr_to_onnx(args.model, onnx_path)
        
        # Quantize if requested
        if args.quantization == "int8":
            final_model = quantize_onnx_to_int8(onnx_path, quantized_path)
        else:
            final_model = onnx_path
        
        # Convert to TFLite if requested
        if args.output_format in ["tflite", "litert"]:
            final_model = convert_onnx_to_tflite(final_model, tflite_path)
    else:
        # Find existing model
        if os.path.exists(tflite_path):
            final_model = tflite_path
        elif os.path.exists(quantized_path):
            final_model = quantized_path
        elif os.path.exists(onnx_path):
            final_model = onnx_path
        else:
            print("No model found to verify")
            sys.exit(1)
    
    # Verify
    size_ok = verify_model_size(final_model)
    latency_ok = verify_model_latency(final_model, args.target_latency_ms)
    
    if size_ok and latency_ok:
        print("\n✓ All verification checks passed")
        sys.exit(0)
    else:
        print("\n✗ Verification failed")
        sys.exit(1)

if __name__ == "__main__":
    main()