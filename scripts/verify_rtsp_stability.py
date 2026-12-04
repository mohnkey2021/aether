#!/usr/bin/env python3
"""
Verify RTSP stream stability over duration
"""

import argparse
import sys
import time
import subprocess
import threading
import queue

class RTSPMonitor:
    def __init__(self, urls, duration):
        self.urls = urls
        self.duration = duration
        self.results = {url: {'frames': 0, 'errors': 0, 'drops': 0, 'latencies': []} for url in urls}
        self.running = False
    
    def monitor_stream(self, url, result_queue):
        """Monitor single RTSP stream using ffprobe"""
        cmd = [
            'ffprobe', '-v', 'error',
            '-select_streams', 'v:0',
            '-show_entries', 'frame=pkt_pts_time,pkt_duration',
            '-of', 'csv=p=0',
            '-i', url
        ]
        
        start_time = time.time()
        last_pts = 0
        
        try:
            proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            
            while self.running and time.time() - start_time < self.duration:
                line = proc.stdout.readline()
                if not line:
                    break
                
                try:
                    parts = line.strip().split(',')
                    if len(parts) >= 2:
                        pts = float(parts[0])
                        duration = float(parts[1])
                        
                        if last_pts > 0:
                            expected_interval = 1.0 / 30  # 30 fps
                            actual_interval = pts - last_pts
                            if actual_interval > expected_interval * 2:
                                self.results[url]['drops'] += 1
                        
                        last_pts = pts
                        self.results[url]['frames'] += 1
                        
                except ValueError:
                    pass
                    
        except Exception as e:
            self.results[url]['errors'] += 1
            result_queue.put(('error', url, str(e)))
    
    def run(self):
        self.running = True
        result_queue = queue.Queue()
        threads = []
        
        for url in self.urls:
            t = threading.Thread(target=self.monitor_stream, args=(url, result_queue))
            t.start()
            threads.append(t)
        
        # Wait for duration
        time.sleep(self.duration)
        self.running = False
        
        for t in threads:
            t.join(timeout=5)
        
        return self.results

def main():
    parser = argparse.ArgumentParser(description="Verify RTSP stream stability")
    parser.add_argument("--urls", nargs='+', default=["rtsp://localhost:8554/test"], help="RTSP URLs to test")
    parser.add_argument("--duration", type=int, default=3600, help="Test duration in seconds")
    parser.add_argument("--min-fps", type=float, default=25, help="Minimum acceptable FPS")
    parser.add_argument("--max-drop-rate", type=float, default=0.01, help="Maximum frame drop rate")
    
    args = parser.parse_args()
    
    print(f"Monitoring {len(args.urls)} streams for {args.duration}s")
    
    monitor = RTSPMonitor(args.urls, args.duration)
    results = monitor.run()
    
    all_passed = True
    
    for url, stats in results.items():
        fps = stats['frames'] / args.duration if args.duration > 0 else 0
        drop_rate = stats['drops'] / max(stats['frames'], 1)
        
        print(f"\nStream: {url}")
        print(f"  Frames received: {stats['frames']}")
        print(f"  Average FPS: {fps:.2f}")
        print(f"  Frame drops: {stats['drops']} ({drop_rate*100:.2f}%)")
        print(f"  Errors: {stats['errors']}")
        
        url_passed = True
        if fps < args.min_fps:
            print(f"  ✗ FPS below minimum ({args.min_fps})")
            url_passed = False
        else:
            print(f"  ✓ FPS acceptable")
        
        if drop_rate > args.max_drop_rate:
            print(f"  ✗ Drop rate too high ({args.max_drop_rate*100:.2f}%)")
            url_passed = False
        else:
            print(f"  ✓ Drop rate acceptable")
        
        if stats['errors'] > 0:
            print(f"  ✗ Errors detected")
            url_passed = False
        else:
            print(f"  ✓ No errors")
        
        if not url_passed:
            all_passed = False
    
    if all_passed:
        print("\n✓ All RTSP streams stable")
        sys.exit(0)
    else:
        print("\n✗ RTSP stability test failed")
        sys.exit(1)

if __name__ == "__main__":
    main()