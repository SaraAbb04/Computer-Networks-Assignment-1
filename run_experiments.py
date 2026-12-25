"""Run the seven required TCP RTT Monitor evaluation scenarios."""
import argparse
import csv
import json
import os
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
PYTHON = sys.executable
CSV_FILE = "experiment_results.csv"
def get_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]
def start_server(port: int, min_delay: float, max_delay: float, drop_rate: float) -> subprocess.Popen:
    proc = subprocess.Popen([PYTHON, "server.py", "--host", "127.0.0.1", "--port", str(port), "--min-delay", str(min_delay), "--max-delay", str(max_delay), "--drop-rate", str(drop_rate), "--csv", CSV_FILE,], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,)
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"Server exited during startup (exit code {proc.returncode}).")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                return proc
        except OSError:
            time.sleep(0.05)
    stop_server(proc)
    raise TimeoutError("Server did not start listening within 5 seconds.")
def stop_server(proc: subprocess.Popen) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=3.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=2.0)
def run_client(client_id: str, port: int, pings: int = 30, window: int = 4, retries: int = 3, init_timeout: float = 500.0,) -> dict:
    command = [PYTHON, "client.py", client_id, str(pings), "--host", "127.0.0.1", "--port", str(port), "--window", str(window), "--max-retries", str(retries), "--initial-timeout", str(init_timeout),]
    started_at = time.monotonic()
    result = subprocess.run(command, capture_output=True, text=True, timeout=180)
    elapsed_ms = (time.monotonic() - started_at) * 1000.0
    if result.returncode != 0:
        raise RuntimeError(f"Client {client_id} failed (exit {result.returncode}).\n" f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}")
    marker = "[STATS SENT]"
    marker_index = result.stdout.rfind(marker)
    if marker_index < 0:
        raise RuntimeError(f"Client {client_id} did not print its final statistics.")
    stats = json.loads(result.stdout[marker_index + len(marker):].strip())
    stats["elapsed_ms"] = round(elapsed_ms, 2)
    return stats
def print_client_result(stats: dict) -> None:
    print(f"{stats['client_id']}: elapsed={stats['elapsed_ms']:.1f}ms, " f"avgRTT={stats['avg_rtt_ms']}, retransmissions={stats['retransmissions']}, " f"loss={stats['packet_loss_rate']}%")
def scenario_1_concurrent_clients() -> None:
    print("\n=== Scenario 1: Five concurrent clients ===")
    port = get_free_port()
    server = start_server(port, 10, 80, 0.05)
    try:
        with ThreadPoolExecutor(max_workers=5) as pool:
            futures = [pool.submit(run_client, f"s1_c{i}", port, 30, 4, 3) for i in range(1, 6)]
            for future in futures:
                print_client_result(future.result())
    finally:
        stop_server(server)
def scenario_2_window_size() -> None:
    print("\n=== Scenario 2: Window Size 1 vs 10 ===")
    port = get_free_port()
    server = start_server(port, 20, 60, 0.0)
    try:
        window_1 = run_client("s2_win1", port, 40, 1, 3)
        window_10 = run_client("s2_win10", port, 40, 10, 3)
        print("Window=1:")
        print_client_result(window_1)
        print("Window=10:")
        print_client_result(window_10)
        if window_1["elapsed_ms"] > 0:
            improvement = ((window_1["elapsed_ms"] - window_10["elapsed_ms"]) / window_1["elapsed_ms"] * 100)
            print(f"Elapsed-time change with Window=10: {improvement:.1f}%")
    finally:
        stop_server(server)
def scenario_3_high_delay() -> None:
    print("\n=== Scenario 3: Increased delay (10ms-200ms) ===")
    port = get_free_port()
    server = start_server(port, 10, 200, 0.0)
    try:
        print_client_result(run_client("s3_delay200", port, 30, 5, 3))
    finally:
        stop_server(server)
def scenario_4_drop_rate() -> None:
    print("\n=== Scenario 4: 30% response drop rate ===")
    port = get_free_port()
    server = start_server(port, 10, 60, 0.30)
    try:
        print_client_result(run_client("s4_drop30", port, 40, 5, 3))
    finally:
        stop_server(server)
def scenario_5_timeout_exceeded() -> None:
    print("\n=== Scenario 5: Delay exceeds initial timeout (800ms-1500ms) ===")
    port = get_free_port()
    server = start_server(port, 800, 1500, 0.0)
    try:
        print_client_result(run_client("s5_late_pong", port, 20, 4, 3, 400.0))
    finally:
        stop_server(server)
def read_line(sock: socket.socket, buffer: bytes = b"") -> tuple[str, bytes]:
    while b"\n" not in buffer:
        chunk = sock.recv(1024)
        if not chunk:
            raise ConnectionError("Server closed the connection unexpectedly.")
        buffer += chunk
    raw_line, buffer = buffer.split(b"\n", 1)
    return raw_line.decode("utf-8", errors="replace").strip(), buffer
def scenario_6_abrupt_disconnect() -> None:
    print("\n=== Scenario 6: Abrupt client disconnection ===")
    port = get_free_port()
    server = start_server(port, 10, 50, 0.0)
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=3.0) as sock:
            sock.sendall(b"HELLO s6_abrupt\n")
            welcome, buffer = read_line(sock)
            sock.sendall(b"PING 1 1\nPING 2 1\n")
            print(f"Disconnected abruptly after {welcome}; no STATS message was sent.")
        print_client_result(run_client("s6_healthy_after", port, 20, 4, 3))
    finally:
        stop_server(server)
def scenario_7_invalid_messages() -> None:
    print("\n=== Scenario 7: Invalid protocol messages ===")
    port = get_free_port()
    server = start_server(port, 5, 20, 0.0)
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=3.0) as sock:
            sock.settimeout(3.0)
            sock.sendall(b"PING 1 1\n")
            print("PING before HELLO ->", read_line(sock)[0])
            sock.sendall(b"HELLO s7_invalid\n")
            print("HELLO ->", read_line(sock)[0])
            sock.sendall(b"UNKNOWN_CMD foo\n")
            print("Unknown command ->", read_line(sock)[0])
            sock.sendall(b"STATS {invalid_json\n")
            print("Invalid JSON ->", read_line(sock)[0])
    finally:
        stop_server(server)
def print_summary_table() -> None:
    if not os.path.exists(CSV_FILE):
        return
    print("\n=== Recorded session summary ===")
    with open(CSV_FILE, newline="", encoding="utf-8") as file:
        for row in csv.DictReader(file):
            print(f"{row['client_id']:18s} | " f"ok={row['successful_pings']}/{row['total_pings']} | " f"retx={row['retransmissions']} | loss={row['packet_loss_rate']}% | " f"avgRTT={row['avg_rtt_ms']} | jitter={row['jitter_ms']} | " f"finalTO={row['timeout_ms']}")
def main() -> None:
    global CSV_FILE
    parser = argparse.ArgumentParser(description="Run all seven required evaluation scenarios.")
    parser.add_argument("--output", default="experiment_results.csv", help="CSV file for session results (overwritten on each run).")
    args = parser.parse_args()
    CSV_FILE = args.output
    if os.path.exists(CSV_FILE):
        os.remove(CSV_FILE)
    scenarios = (scenario_1_concurrent_clients, scenario_2_window_size, scenario_3_high_delay, scenario_4_drop_rate, scenario_5_timeout_exceeded, scenario_6_abrupt_disconnect, scenario_7_invalid_messages,)
    for scenario in scenarios:
        scenario()
    print_summary_table()
if __name__ == "__main__":
    main()