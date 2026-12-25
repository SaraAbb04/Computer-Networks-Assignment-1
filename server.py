"""Multi-threaded TCP RTT Monitor Server with network condition simulation."""
import argparse
import csv
import json
import os
import random
import threading
import time
import uuid
from typing import Dict, Optional, Tuple
CSV_COLUMNS = ["client_id", "session_id", "total_pings", "successful_pings", "lost_pings", "total_attempts", "retransmissions", "packet_loss_rate", "valid_rtt_samples", "avg_rtt_ms", "min_rtt_ms", "max_rtt_ms", "jitter_ms", "estimated_rtt_ms", "dev_rtt_ms", "timeout_ms",]
class CSVStorage:
    """Thread-safe CSV writer preventing duplicate session entries."""
    def __init__(self, filepath: str = "results.csv") -> None:
        self.filepath = filepath
        self._lock = threading.Lock()
        self._recorded_sessions = set()
        self._init_file()
    def _init_file(self) -> None:
        with self._lock:
            exists = os.path.exists(self.filepath) and os.path.getsize(self.filepath) > 0
            if not exists:
                with open(self.filepath, "w", newline="", encoding="utf-8") as f:
                    writer = csv.writer(f)
                    writer.writerow(CSV_COLUMNS)
            else:
                with open(self.filepath, "r", newline="", encoding="utf-8") as f:
                    reader = csv.DictReader(f)
                    for row in reader:
                        sid = row.get("session_id")
                        if sid:
                            self._recorded_sessions.add(sid)
    def append_stats(self, stats: dict) -> Tuple[bool, str]:
        session_id = str(stats.get("session_id", ""))
        if not session_id:
            return False, "ERR_MISSING_SESSION"
        with self._lock:
            if session_id in self._recorded_sessions:
                return False, "ERR_DUPLICATE_SESSION"
            row = [stats.get(col, "") for col in CSV_COLUMNS]
            with open(self.filepath, "a", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(row)
            self._recorded_sessions.add(session_id)
            return True, "OK"
def validate_stats_payload(payload: dict) -> bool:
    required_keys = {"client_id", "session_id", "total_pings", "successful_pings", "lost_pings", "total_attempts", "retransmissions", "packet_loss_rate", "valid_rtt_samples", "avg_rtt_ms", "min_rtt_ms", "max_rtt_ms", "jitter_ms", "estimated_rtt_ms", "dev_rtt_ms", "timeout_ms",}
    if not isinstance(payload, dict) or not required_keys.issubset(payload.keys()):
        return False
    if not isinstance(payload["client_id"], str) or not payload["client_id"]:
        return False
    if not isinstance(payload["session_id"], str) or not payload["session_id"]:
        return False
    return True
class ClientSessionHandler(threading.Thread):
    def __init__(self, conn, addr, min_delay_ms: float, max_delay_ms: float, drop_rate: float, storage: CSVStorage,) -> None:
        super().__init__(daemon=True)
        self.conn = conn
        self.addr = addr
        self.min_delay_ms = min_delay_ms
        self.max_delay_ms = max_delay_ms
        self.drop_rate = drop_rate
        self.storage = storage
        self.send_lock = threading.Lock()
        self.active_workers = []
        self.workers_lock = threading.Lock()
        self.hello_received = False
        self.client_id: Optional[str] = None
        self.session_id: Optional[str] = None
        self.stats_recorded = False
    def send_line(self, line: str) -> bool:
        data = (line.rstrip("\r\n") + "\n").encode("utf-8")
        try:
            with self.send_lock:
                self.conn.sendall(data)
            return True
        except OSError:
            return False
    def _handle_ping_worker(self, seq: int, attempt: int) -> None:
        delay_ms = random.uniform(self.min_delay_ms, self.max_delay_ms)
        time.sleep(delay_ms / 1000.0)
        if random.random() < self.drop_rate:
            return
        self.send_line(f"PONG {seq} {attempt}")
    def handle_line(self, line: str) -> bool:
        line = line.strip()
        if not line:
            return True
        parts = line.split(" ", 1)
        cmd = parts[0]
        if cmd == "HELLO":
            if len(parts) < 2 or not parts[1].strip() or " " in parts[1].strip():
                self.send_line("ERROR ERR_INVALID_HELLO")
                return True
            self.client_id = parts[1].strip()
            self.session_id = uuid.uuid4().hex[:12]
            self.hello_received = True
            self.send_line(f"WELCOME {self.client_id} {self.session_id}")
            return True
        if cmd == "PING":
            if not self.hello_received:
                self.send_line("ERROR ERR_PING_BEFORE_HELLO")
                return True
            if len(parts) < 2:
                self.send_line("ERROR ERR_INVALID_PING")
                return True
            tokens = parts[1].strip().split()
            if len(tokens) != 2:
                self.send_line("ERROR ERR_INVALID_PING")
                return True
            try:
                seq = int(tokens[0])
                attempt = int(tokens[1])
                if seq < 1 or attempt < 1:
                    raise ValueError
            except ValueError:
                self.send_line("ERROR ERR_INVALID_PING")
                return True
            worker = threading.Thread(target=self._handle_ping_worker, args=(seq, attempt), daemon=True)
            with self.workers_lock:
                self.active_workers.append(worker)
            worker.start()
            return True
        if cmd == "STATS":
            if not self.hello_received:
                self.send_line("ERROR ERR_STATS_BEFORE_HELLO")
                return True
            if len(parts) < 2:
                self.send_line("ERROR ERR_INVALID_STATS_JSON")
                return True
            try:
                payload = json.loads(parts[1])
            except json.JSONDecodeError:
                self.send_line("ERROR ERR_INVALID_STATS_JSON")
                return True
            if not validate_stats_payload(payload):
                self.send_line("ERROR ERR_INVALID_STATS_SCHEMA")
                return True
            if payload["session_id"] != self.session_id:
                self.send_line("ERROR ERR_SESSION_MISMATCH")
                return True
            ok, reason = self.storage.append_stats(payload)
            if not ok:
                self.send_line(f"ERROR {reason}")
                return True
            self.stats_recorded = True
            self.send_line(f"STATS_OK {self.session_id}")
            return False
        self.send_line("ERROR ERR_UNKNOWN_COMMAND")
        return True
    def run(self) -> None:
        buffer = b""
        try:
            while True:
                chunk = self.conn.recv(4096)
                if not chunk:
                    break
                buffer += chunk
                while b"\n" in buffer:
                    raw_line, buffer = buffer.split(b"\n", 1)
                    line = raw_line.decode("utf-8", errors="replace")
                    should_continue = self.handle_line(line)
                    if not should_continue:
                        return
        except OSError:
            pass
        finally:
            with self.workers_lock:
                workers = list(self.active_workers)
            for w in workers:
                w.join(timeout=2.0)
            try:
                self.conn.close()
            except OSError:
                pass
def run_server(host: str, port: int, min_delay: float, max_delay: float, drop_rate: float, csv_path: str) -> None:
    if min_delay < 0 or max_delay < min_delay:
        raise ValueError("Invalid delay bounds.")
    if not (0.0 <= drop_rate <= 1.0):
        raise ValueError("drop_rate must be between 0.0 and 1.0.")
    storage = CSVStorage(csv_path)
    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind((host, port))
    server_sock.listen(128)
    print(f"[SERVER] Listening on {host}:{port} " f"(min_delay={min_delay}ms, max_delay={max_delay}ms, drop_rate={drop_rate})")
    try:
        while True:
            conn, addr = server_sock.accept()
            handler = ClientSessionHandler(conn, addr, min_delay, max_delay, drop_rate, storage)
            handler.start()
    except KeyboardInterrupt:
        print("\n[SERVER] Shutting down...")
    finally:
        server_sock.close()
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="TCP RTT Monitor Server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument("--min-delay", type=float, default=10.0)
    parser.add_argument("--max-delay", type=float, default=100.0)
    parser.add_argument("--drop-rate", type=float, default=0.0)
    parser.add_argument("--csv", default="results.csv")
    return parser.parse_args()
if __name__ == "__main__":
    import socket
    args = parse_args()
    run_server(args.host, args.port, args.min_delay, args.max_delay, args.drop_rate, args.csv)
