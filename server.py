"""Multi-threaded TCP RTT Monitor server and application-layer network simulator."""
import argparse
import csv
import json
import math
import os
import random
import socket
import threading
import uuid
from typing import Optional, Tuple
CSV_COLUMNS = ["client_id", "session_id", "total_pings", "successful_pings", "lost_pings", "total_attempts", "retransmissions", "packet_loss_rate", "valid_rtt_samples", "avg_rtt_ms", "min_rtt_ms", "max_rtt_ms", "jitter_ms", "estimated_rtt_ms", "dev_rtt_ms", "timeout_ms",]
INTEGER_FIELDS = ("total_pings", "successful_pings", "lost_pings", "total_attempts", "retransmissions", "valid_rtt_samples",)
OPTIONAL_FLOAT_FIELDS = ("avg_rtt_ms", "min_rtt_ms", "max_rtt_ms", "jitter_ms", "estimated_rtt_ms", "dev_rtt_ms",)
class CSVStorage:
    """Thread-safe CSV writer that prevents duplicate session rows."""
    def __init__(self, filepath: str = "results.csv") -> None:
        self.filepath = filepath
        self._lock = threading.Lock()
        self._recorded_sessions = set()
        self._init_file()
    def _init_file(self) -> None:
        directory = os.path.dirname(os.path.abspath(self.filepath))
        os.makedirs(directory, exist_ok=True)
        with self._lock:
            exists = os.path.exists(self.filepath) and os.path.getsize(self.filepath) > 0
            if not exists:
                with open(self.filepath, "w", newline="", encoding="utf-8") as file:
                    csv.writer(file).writerow(CSV_COLUMNS)
                return
            with open(self.filepath, "r", newline="", encoding="utf-8") as file:
                reader = csv.DictReader(file)
                if reader.fieldnames != CSV_COLUMNS:
                    raise ValueError("Existing CSV header does not match the protocol.")
                for row in reader:
                    session_id = row.get("session_id")
                    if session_id:
                        self._recorded_sessions.add(session_id)
    def append_stats(self, stats: dict) -> Tuple[bool, str]:
        session_id = stats.get("session_id")
        if not isinstance(session_id, str) or not session_id:
            return False, "ERR_MISSING_SESSION"
        with self._lock:
            if session_id in self._recorded_sessions:
                return False, "ERR_DUPLICATE_SESSION"
            row = [stats.get(column, "") for column in CSV_COLUMNS]
            with open(self.filepath, "a", newline="", encoding="utf-8") as file:
                csv.writer(file).writerow(row)
            self._recorded_sessions.add(session_id)
        return True, "OK"
def validate_stats_payload(payload: object) -> bool:
    """Validate the complete STATS schema, types, finite values, and count invariants."""
    required = set(CSV_COLUMNS)
    if not isinstance(payload, dict) or not required.issubset(payload):
        return False
    client_id = payload["client_id"]
    session_id = payload["session_id"]
    if (not isinstance(client_id, str) or not client_id or any(char.isspace() for char in client_id) or not isinstance(session_id, str) or not session_id):
        return False
    for field in INTEGER_FIELDS:
        value = payload[field]
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            return False
    total = payload["total_pings"]
    successful = payload["successful_pings"]
    lost = payload["lost_pings"]
    attempts = payload["total_attempts"]
    retransmissions = payload["retransmissions"]
    samples = payload["valid_rtt_samples"]
    if total < 20 or successful + lost != total:
        return False
    if attempts < total or retransmissions != attempts - total:
        return False
    if samples > successful:
        return False
    numeric_fields = ("packet_loss_rate", "timeout_ms") + OPTIONAL_FLOAT_FIELDS
    for field in numeric_fields:
        value = payload[field]
        if field in OPTIONAL_FLOAT_FIELDS and value is None:
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return False
        try:
            if not math.isfinite(value) or value < 0:
                return False
        except OverflowError:
            return False
    if payload["packet_loss_rate"] > 100 or payload["timeout_ms"] <= 0:
        return False
    expected_loss = (lost / total) * 100.0
    if not math.isclose(payload["packet_loss_rate"], expected_loss, abs_tol=0.01):
        return False
    if samples == 0:
        if any(payload[field] is not None for field in OPTIONAL_FLOAT_FIELDS):
            return False
    else:
        required_rtt = ("avg_rtt_ms", "min_rtt_ms", "max_rtt_ms", "estimated_rtt_ms", "dev_rtt_ms")
        if any(payload[field] is None for field in required_rtt):
            return False
        if not payload["min_rtt_ms"] <= payload["avg_rtt_ms"] <= payload["max_rtt_ms"]:
            return False
    return (payload["jitter_ms"] is None) if samples < 2 else (payload["jitter_ms"] is not None)
class ClientSessionHandler(threading.Thread):
    def __init__(self, conn: socket.socket, addr, min_delay_ms: float, max_delay_ms: float, drop_rate: float, storage: CSVStorage,) -> None:
        super().__init__(daemon=True)
        self.conn = conn
        self.addr = addr
        self.min_delay_ms = min_delay_ms
        self.max_delay_ms = max_delay_ms
        self.drop_rate = drop_rate
        self.storage = storage
        self.send_lock = threading.Lock()
        self.workers_lock = threading.Lock()
        self.active_workers = set()
        self.worker_stop_event = threading.Event()
        self.hello_received = False
        self.client_id: Optional[str] = None
        self.session_id: Optional[str] = None
    def send_line(self, line: str) -> bool:
        data = (line.rstrip("\r\n") + "\n").encode("utf-8")
        try:
            with self.send_lock:
                self.conn.sendall(data)
            return True
        except OSError:
            return False
    def _handle_ping_worker(self, seq: int, attempt: int) -> None:
        try:
            delay_ms = random.uniform(self.min_delay_ms, self.max_delay_ms)
            if self.worker_stop_event.wait(delay_ms / 1000.0):
                return
            if random.random() < self.drop_rate or self.worker_stop_event.is_set():
                return
            self.send_line(f"PONG {seq} {attempt}")
        finally:
            with self.workers_lock:
                self.active_workers.discard(threading.current_thread())

    def handle_line(self, line: str) -> bool:
        line = line.strip()
        if not line:
            return True
        parts = line.split(" ", 1)
        command = parts[0]
        if command == "HELLO":
            client_id = parts[1].strip() if len(parts) == 2 else ""
            if self.hello_received or not client_id or any(ch.isspace() for ch in client_id):
                self.send_line("ERROR ERR_INVALID_HELLO")
                return True
            self.client_id = client_id
            self.session_id = uuid.uuid4().hex
            self.hello_received = True
            self.send_line(f"WELCOME {self.client_id} {self.session_id}")
            return True
        if command == "PING":
            if not self.hello_received:
                self.send_line("ERROR ERR_PING_BEFORE_HELLO")
                return True
            tokens = parts[1].split() if len(parts) == 2 else []
            if len(tokens) != 2:
                self.send_line("ERROR ERR_INVALID_PING")
                return True
            try:
                seq, attempt = int(tokens[0]), int(tokens[1])
            except ValueError:
                self.send_line("ERROR ERR_INVALID_PING")
                return True
            if seq < 1 or attempt < 1:
                self.send_line("ERROR ERR_INVALID_PING")
                return True
            worker = threading.Thread(target=self._handle_ping_worker, args=(seq, attempt), daemon=True)
            with self.workers_lock:
                self.active_workers.add(worker)
            worker.start()
            return True
        if command == "STATS":
            if not self.hello_received:
                self.send_line("ERROR ERR_STATS_BEFORE_HELLO")
                return True
            if len(parts) != 2:
                self.send_line("ERROR ERR_INVALID_STATS_JSON")
                return True
            try:
                payload = json.loads(parts[1])
            except (json.JSONDecodeError, TypeError):
                self.send_line("ERROR ERR_INVALID_STATS_JSON")
                return True
            if not validate_stats_payload(payload):
                self.send_line("ERROR ERR_INVALID_STATS_SCHEMA")
                return True
            if payload["session_id"] != self.session_id:
                self.send_line("ERROR ERR_SESSION_MISMATCH")
                return True
            if payload["client_id"] != self.client_id:
                self.send_line("ERROR ERR_CLIENT_MISMATCH")
                return True
            try:
                ok, reason = self.storage.append_stats(payload)
            except OSError:
                self.send_line("ERROR ERR_STORAGE")
                return False
            if not ok:
                self.send_line(f"ERROR {reason}")
                return True
            self.worker_stop_event.set()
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
                    if len(raw_line) > 65536:
                        self.send_line("ERROR ERR_MESSAGE_TOO_LARGE")
                        return
                    try:
                        line = raw_line.decode("utf-8")
                    except UnicodeDecodeError:
                        self.send_line("ERROR ERR_INVALID_ENCODING")
                        continue
                    if not self.handle_line(line):
                        return
                if len(buffer) > 65536:
                    self.send_line("ERROR ERR_MESSAGE_TOO_LARGE")
                    return
        except OSError:
            pass
        finally:
            self.worker_stop_event.set()
            try:
                self.conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            with self.workers_lock:
                workers = list(self.active_workers)
            for worker in workers:
                worker.join()
            self.conn.close()
def run_server(host: str, port: int, min_delay: float, max_delay: float, drop_rate: float, csv_path: str, stop_event: Optional[threading.Event] = None,) -> None:
    if not all(math.isfinite(x) for x in (min_delay, max_delay, drop_rate)) or min_delay < 0 or max_delay < min_delay:
        raise ValueError("Invalid delay bounds.")
    if not 0.0 <= drop_rate <= 1.0:
        raise ValueError("drop_rate must be between 0.0 and 1.0.")
    if not 1 <= port <= 65535:
        raise ValueError("port must be between 1 and 65535.")
    storage = CSVStorage(csv_path)
    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.settimeout(0.2)
    server_sock.bind((host, port))
    server_sock.listen(128)
    print(f"[SERVER] Listening on {host}:{port} " f"(min_delay={min_delay}ms, max_delay={max_delay}ms, drop_rate={drop_rate})")
    try:
        while stop_event is None or not stop_event.is_set():
            try:
                conn, addr = server_sock.accept()
            except socket.timeout:
                continue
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
    args = parse_args()
    run_server(args.host, args.port, args.min_delay, args.max_delay, args.drop_rate, args.csv)