"""Automated runner for the 7 required evaluation scenarios of TCP RTT Monitor."""
import csv
import os
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
PYTHON = sys.executable
CSV_FILE = "experiment_results.csv"
def get_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]
def start_server(port: int, min_delay: float, max_delay: float, drop_rate: float) -> subprocess.Popen:
    proc = subprocess.Popen([PYTHON, "server.py", "--host", "127.0.0.1", "--port", str(port), "--min-delay", str(min_delay), "--max-delay", str(max_delay), "--drop-rate", str(drop_rate), "--csv", CSV_FILE,], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,)
    time.sleep(0.35)
    return proc
def stop_server(proc: subprocess.Popen) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=3)
    except subprocess.TimeoutExpired:
        proc.kill()
def run_client(client_id: str, port: int, pings: int = 30, window: int = 4, retries: int = 3, init_timeout: float = 500.0,) -> float:
    t0 = time.monotonic()
    res = subprocess.run([PYTHON, "client.py", client_id, str(pings), "--host", "127.0.0.1", "--port", str(port), "--window", str(window), "--max-retries", str(retries), "--initial-timeout", str(init_timeout),], capture_output=True, text=True, check=True,)
    elapsed_ms = (time.monotonic() - t0) * 1000.0
    return elapsed_ms
def scenario_1_concurrent_clients():
    print("\n=== Scenario 1: 5 Concurrent Clients ===")
    port = get_free_port()
    srv = start_server(port, min_delay=10, max_delay=80, drop_rate=0.05)
    try:
        with ThreadPoolExecutor(max_workers=5) as pool:
            futures = [pool.submit(run_client, f"s1_c{i}", port, 30, 4, 3) for i in range(1, 6)]
            durations = [f.result() for f in futures]
        print(f"All 5 clients completed. Elapsed times (ms): {[round(d, 1) for d in durations]}")
    finally:
        stop_server(srv)
def scenario_2_window_size():
    print("\n=== Scenario 2: Window Size 1 vs 10 ===")
    port = get_free_port()
    srv = start_server(port, min_delay=20, max_delay=60, drop_rate=0.0)
    try:
        t_w1 = run_client("s2_win1", port, pings=40, window=1, retries=3)
        t_w10 = run_client("s2_win10", port, pings=40, window=10, retries=3)
        print(f"Window=1 total time: {t_w1:.1f} ms | Window=10 total time: {t_w10:.1f} ms")
    finally:
        stop_server(srv)
def scenario_3_high_delay():
    print("\n=== Scenario 3: Increased Network Delay (10ms - 200ms) ===")
    port = get_free_port()
    srv = start_server(port, min_delay=10, max_delay=200, drop_rate=0.0)
    try:
        t = run_client("s3_delay200", port, pings=30, window=5, retries=3)
        print(f"Completed in {t:.1f} ms")
    finally:
        stop_server(srv)
def scenario_4_drop_rate():
    print("\n=== Scenario 4: 30% Drop Rate ===")
    port = get_free_port()
    srv = start_server(port, min_delay=10, max_delay=60, drop_rate=0.30)
    try:
        t = run_client("s4_drop30", port, pings=40, window=5, retries=3)
        print(f"Completed in {t:.1f} ms")
    finally:
        stop_server(srv)
def scenario_5_timeout_exceeded():
    print("\n=== Scenario 5: Delay Exceeding Initial Timeout (800ms - 1500ms) ===")
    port = get_free_port()
    srv = start_server(port, min_delay=800, max_delay=1500, drop_rate=0.0)
    try:
        t = run_client("s5_late_pong", port, pings=20, window=4, retries=3, init_timeout=400.0)
        print(f"Completed in {t:.1f} ms")
    finally:
        stop_server(srv)
def scenario_6_abrupt_disconnect():
    print("\n=== Scenario 6: Abrupt Client Disconnection ===")
    port = get_free_port()
    srv = start_server(port, min_delay=10, max_delay=50, drop_rate=0.0)
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=3.0) as s:
            s.sendall(b"HELLO s6_abrupt\n")
            welcome = s.recv(1024).decode().strip()
            s.sendall(b"PING 1 1\nPING 2 1\n")
            time.sleep(0.05)
            # Close abruptly without STATS
        print(f"Abrupt client disconnected after '{welcome}'. Verifying server health...")
        t = run_client("s6_healthy_after", port, pings=20, window=4)
        print(f"Healthy client succeeded after abrupt disconnect in {t:.1f} ms")
    finally:
        stop_server(srv)
def scenario_7_invalid_messages():
    print("\n=== Scenario 7: Invalid Protocol Messages ===")
    port = get_free_port()
    srv = start_server(port, min_delay=5, max_delay=20, drop_rate=0.0)
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=3.0) as s:
            s.settimeout(2.0)
            s.sendall(b"PING 1 1\n")
            print("Before HELLO ->", s.recv(1024).decode().strip())

            s.sendall(b"HELLO s7_invalid\n")
            print("Valid HELLO ->", s.recv(1024).decode().strip())

            s.sendall(b"UNKNOWN_CMD foo\n")
            print("Unknown cmd ->", s.recv(1024).decode().strip())

            s.sendall(b"STATS {invalid_json\n")
            print("Bad STATS JSON ->", s.recv(1024).decode().strip())
    finally:
        stop_server(srv)
def print_summary_table():
    if not os.path.exists(CSV_FILE):
        return
    print("\n=== Recorded Sessions Summary (from CSV) ===")
    with open(CSV_FILE, "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            print(f"{row['client_id']:18s} | ok={row['successful_pings']:>2s}/{row['total_pings']:<2s} | " f"retx={row['retransmissions']:>2s} | loss={row['packet_loss_rate']:>6s}% | " f"avgRTT={str(row['avg_rtt_ms']):>8s} | jitter={str(row['jitter_ms']):>7s} | " f"finalTO={row['timeout_ms']:>8s}")
if __name__ == "__main__":
    if os.path.exists(CSV_FILE):
        os.remove(CSV_FILE)
    scenario_1_concurrent_clients()
    scenario_2_window_size()
    scenario_3_high_delay()
    scenario_4_drop_rate()
    scenario_5_timeout_exceeded()
    scenario_6_abrupt_disconnect()
    scenario_7_invalid_messages()
    print_summary_table()