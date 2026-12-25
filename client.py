"""TCP RTT Monitor Client with Window-Based Transmission and Karn's Algorithm."""
import argparse
import json
import socket
import threading
import time
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple
ALPHA = 0.125
BETA = 0.25
K_FACTOR = 4.0
INITIAL_TIMEOUT_MS = 500.0
MAX_TIMEOUT_MS = 10000.0
@dataclass
class PingState:
    seq: int
    attempt: int = 1
    sent_time: float = 0.0
    attempt_timeout_ms: float = INITIAL_TIMEOUT_MS
    status: str = "PENDING"  # PENDING | SUCCESS | FAILED
class RTTMonitorClient:
    def __init__(self, client_id: str, total_pings: int, host: str = "127.0.0.1", port: int = 5000, window_size: int = 4, max_retries: int = 3, initial_timeout_ms: float = INITIAL_TIMEOUT_MS,) -> None:
        if total_pings < 20:
            raise ValueError("total_pings must be at least 20.")
        if window_size < 1:
            raise ValueError("window_size must be at least 1.")
        self.client_id = client_id
        self.total_pings = total_pings
        self.host = host
        self.port = port
        self.window_size = window_size
        self.max_retries = max_retries
        self.sock: Optional[socket.socket] = None
        self.session_id: Optional[str] = None
        self.lock = threading.Lock()
        self.send_lock = threading.Lock()
        self.stop_event = threading.Event()
        self.stats_ack_event = threading.Event()
        self.next_seq_to_send = 1
        self.in_flight: Dict[int, PingState] = {}
        self.completed: Dict[int, PingState] = {}
        self.valid_rtt_samples: List[Tuple[int, float]] = []  # (seq, rtt_ms)
        self.total_attempts = 0
        self.retransmissions = 0
        self.estimated_rtt_ms: Optional[float] = None
        self.dev_rtt_ms: Optional[float] = None
        self.timeout_interval_ms: float = initial_timeout_ms
    def _send_line(self, line: str) -> None:
        assert self.sock is not None
        payload = (line.rstrip("\r\n") + "\n").encode("utf-8")
        with self.send_lock:
            self.sock.sendall(payload)
    def _update_rtt_karn(self, seq: int, attempt: int, sample_rtt_ms: float) -> None:
        if attempt > 1:
            # Karn's algorithm: exclude retransmitted attempts from RTT estimation
            return
        self.valid_rtt_samples.append((seq, sample_rtt_ms))
        if self.estimated_rtt_ms is None or self.dev_rtt_ms is None:
            self.estimated_rtt_ms = sample_rtt_ms
            self.dev_rtt_ms = sample_rtt_ms / 2.0
        else:
            self.dev_rtt_ms = (1.0 - BETA) * self.dev_rtt_ms + BETA * abs(sample_rtt_ms - self.estimated_rtt_ms)
            self.estimated_rtt_ms = (1.0 - ALPHA) * self.estimated_rtt_ms + ALPHA * sample_rtt_ms
        self.timeout_interval_ms = min(MAX_TIMEOUT_MS, max(50.0, self.estimated_rtt_ms + K_FACTOR * self.dev_rtt_ms),)
    def _receiver_loop(self) -> None:
        assert self.sock is not None
        buffer = b""
        try:
            while not self.stop_event.is_set():
                chunk = self.sock.recv(4096)
                if not chunk:
                    break
                buffer += chunk
                while b"\n" in buffer:
                    raw_line, buffer = buffer.split(b"\n", 1)
                    line = raw_line.decode("utf-8", errors="replace").strip()
                    if not line:
                        continue
                    self._handle_server_line(line)
        except OSError:
            pass
    def _handle_server_line(self, line: str) -> None:
        parts = line.split(" ", 1)
        cmd = parts[0]
        if cmd == "PONG" and len(parts) == 2:
            tokens = parts[1].strip().split()
            if len(tokens) != 2:
                return
            try:
                seq = int(tokens[0])
                attempt = int(tokens[1])
            except ValueError:
                return
            now = time.monotonic()
            with self.lock:
                if seq in self.completed:
                    # Late/duplicate response after completion or final failure
                    return
                state = self.in_flight.get(seq)
                if state is None:
                    return
                state.status = "SUCCESS"
                self.completed[seq] = self.in_flight.pop(seq)
                if attempt == state.attempt:
                    sample_rtt_ms = (now - state.sent_time) * 1000.0
                    self._update_rtt_karn(seq, attempt, sample_rtt_ms)
                    print(f"[PONG] seq={seq} attempt={attempt} RTT={sample_rtt_ms:.2f}ms " f"Est={self.estimated_rtt_ms:.2f}ms Dev={self.dev_rtt_ms:.2f}ms " f"TO={self.timeout_interval_ms:.2f}ms InFlight={len(self.in_flight)}")
                else:
                    # Response from an earlier attempt before final failure -> success, no RTT sample
                    print(f"[PONG-LATE-OK] seq={seq} pong_attempt={attempt} " f"current_attempt={state.attempt} (RTT sample skipped)")
        elif cmd == "STATS_OK" and len(parts) == 2:
            if parts[1].strip() == self.session_id:
                self.stats_ack_event.set()
        elif cmd == "ERROR":
            print(f"[SERVER ERROR] {line}")
    def _compute_stats(self) -> dict:
        successful = sum(1 for s in self.completed.values() if s.status == "SUCCESS")
        lost = self.total_pings - successful
        packet_loss_rate = (lost / self.total_pings) * 100.0
        samples_sorted = sorted(self.valid_rtt_samples, key=lambda x: x[0])
        values = [rtt for _, rtt in samples_sorted]
        n_valid = len(values)
        if n_valid > 0:
            avg_rtt = sum(values) / n_valid
            min_rtt = min(values)
            max_rtt = max(values)
        else:
            avg_rtt = None
            min_rtt = None
            max_rtt = None
        if n_valid >= 2:
            diffs = [abs(values[i] - values[i - 1]) for i in range(1, n_valid)]
            jitter = sum(diffs) / len(diffs)
        else:
            jitter = None
        return {"client_id": self.client_id, "session_id": self.session_id, "total_pings": self.total_pings, "successful_pings": successful, "lost_pings": lost, "total_attempts": self.total_attempts, "retransmissions": self.retransmissions, "packet_loss_rate": round(packet_loss_rate, 4), "valid_rtt_samples": n_valid, "avg_rtt_ms": round(avg_rtt, 4) if avg_rtt is not None else None, "min_rtt_ms": round(min_rtt, 4) if min_rtt is not None else None, "max_rtt_ms": round(max_rtt, 4) if max_rtt is not None else None, "jitter_ms": round(jitter, 4) if jitter is not None else None, "estimated_rtt_ms": (round(self.estimated_rtt_ms, 4) if self.estimated_rtt_ms is not None else None), "dev_rtt_ms": round(self.dev_rtt_ms, 4) if self.dev_rtt_ms is not None else None, "timeout_ms": round(self.timeout_interval_ms, 4),}
    def run(self) -> dict:
        self.sock = socket.create_connection((self.host, self.port), timeout=10.0)
        self.sock.settimeout(None)
        # Handshake
        self._send_line(f"HELLO {self.client_id}")
        buffer = b""
        while self.session_id is None:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise RuntimeError("Connection closed before WELCOME.")
            buffer += chunk
            while b"\n" in buffer:
                raw_line, buffer = buffer.split(b"\n", 1)
                line = raw_line.decode("utf-8", errors="replace").strip()
                if line.startswith("WELCOME "):
                    parts = line.split()
                    if len(parts) >= 3:
                        self.session_id = parts[2]
                        break
                elif line.startswith("ERROR "):
                    raise RuntimeError(f"Handshake failed: {line}")
        receiver = threading.Thread(target=self._receiver_loop, daemon=True)
        receiver.start()
        try:
            while True:
                now = time.monotonic()
                with self.lock:
                    # 1. Check timeouts and retransmit / mark failed
                    timed_out_seqs = [seq for seq, st in self.in_flight.items() if (now - st.sent_time) * 1000.0 >= st.attempt_timeout_ms]
                    for seq in timed_out_seqs:
                        st = self.in_flight[seq]
                        self.timeout_interval_ms = min(MAX_TIMEOUT_MS, self.timeout_interval_ms * 2.0)
                        if st.attempt <= self.max_retries:
                            st.attempt += 1
                            st.sent_time = time.monotonic()
                            st.attempt_timeout_ms = self.timeout_interval_ms
                            self.total_attempts += 1
                            self.retransmissions += 1
                            self._send_line(f"PING {st.seq} {st.attempt}")
                            print(f"[RETRY] seq={st.seq} attempt={st.attempt} " f"new_TO={self.timeout_interval_ms:.2f}ms")
                        else:
                            st.status = "FAILED"
                            self.completed[seq] = self.in_flight.pop(seq)
                            print(f"[FAILED] seq={st.seq} after {self.max_retries + 1} attempts")
                    # 2. Fill window with new PINGs
                    while (self.next_seq_to_send <= self.total_pings and len(self.in_flight) < self.window_size):
                        seq = self.next_seq_to_send
                        self.next_seq_to_send += 1
                        timeout_snapshot = self.timeout_interval_ms
                        state = PingState(seq=seq, attempt=1, sent_time=time.monotonic(), attempt_timeout_ms=timeout_snapshot,)
                        self.in_flight[seq] = state
                        self.total_attempts += 1
                        self._send_line(f"PING {seq} 1")
                    done = self.next_seq_to_send > self.total_pings and len(self.in_flight) == 0
                if done:
                    break
                time.sleep(0.005)
            stats = self._compute_stats()
            stats_line = "STATS " + json.dumps(stats, separators=(",", ":"))
            self._send_line(stats_line)
            self.stats_ack_event.wait(timeout=5.0)
            return stats
        finally:
            self.stop_event.set()
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self.sock.close()
            except OSError:
                pass
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="TCP RTT Monitor Client")
    parser.add_argument("client_id", help="Client identifier without spaces")
    parser.add_argument("total_pings", type=int, help="Number of PING requests (>= 20)")
    parser.add_argument("--window", type=int, default=4, help="Window size")
    parser.add_argument("--max-retries", type=int, default=3, help="Max retransmissions per PING")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument("--initial-timeout", type=float, default=INITIAL_TIMEOUT_MS)
    return parser.parse_args()
if __name__ == "__main__":
    args = parse_args()
    client = RTTMonitorClient(client_id=args.client_id, total_pings=args.total_pings, host=args.host, port=args.port, window_size=args.window, max_retries=args.max_retries, initial_timeout_ms=args.initial_timeout,)
    result = client.run()
    print("[STATS SENT]", json.dumps(result, indent=2))
