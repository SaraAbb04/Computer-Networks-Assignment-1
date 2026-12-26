"""TCP RTT Monitor client with window-based transmission and Karn's algorithm."""
import argparse
import json
import math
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
MIN_TIMEOUT_MS = 50.0
@dataclass
class PingState:
    seq: int
    attempt: int = 1
    sent_time: float = 0.0
    attempt_timeout_ms: float = INITIAL_TIMEOUT_MS
    status: str = "PENDING"  # PENDING | SUCCESS | FAILED
class RTTMonitorClient:
    def __init__(self, client_id: str, total_pings: int, host: str = "127.0.0.1", port: int = 5000, window_size: int = 4, max_retries: int = 3, initial_timeout_ms: float = INITIAL_TIMEOUT_MS,) -> None:
        if not client_id or any(char.isspace() for char in client_id):
            raise ValueError("client_id must be non-empty and contain no whitespace.")
        if total_pings < 20:
            raise ValueError("total_pings must be at least 20.")
        if window_size < 1:
            raise ValueError("window_size must be at least 1.")
        if max_retries < 0:
            raise ValueError("max_retries must be non-negative.")
        if not math.isfinite(initial_timeout_ms) or initial_timeout_ms <= 0:
            raise ValueError("initial_timeout_ms must be positive.")
        if not 1 <= port <= 65535:
            raise ValueError("port must be between 1 and 65535.")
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
        self.receiver_done = threading.Event()
        self.backed_off_timeouts = set()
        self.server_error: Optional[str] = None
        self.next_seq_to_send = 1
        self.in_flight: Dict[int, PingState] = {}
        self.completed: Dict[int, PingState] = {}
        self.valid_rtt_samples: List[Tuple[int, float]] = []
        self.total_attempts = 0
        self.retransmissions = 0
        self.estimated_rtt_ms: Optional[float] = None
        self.dev_rtt_ms: Optional[float] = None
        self.timeout_interval_ms = initial_timeout_ms
    def _send_line(self, line: str) -> None:
        if self.sock is None:
            raise RuntimeError("Client socket is not connected.")
        payload = (line.rstrip("\r\n") + "\n").encode("utf-8")
        with self.send_lock:
            self.sock.sendall(payload)
    def _update_rtt_karn(self, seq: int, attempt: int, sample_rtt_ms: float) -> None:
        # Karn's algorithm: never use RTT samples from retransmitted requests.
        if attempt > 1:
            return
        self.valid_rtt_samples.append((seq, sample_rtt_ms))
        if self.estimated_rtt_ms is None or self.dev_rtt_ms is None:
            self.estimated_rtt_ms = sample_rtt_ms
            self.dev_rtt_ms = sample_rtt_ms / 2.0
        else:
            # DevRTT uses the previous EstimatedRTT, as required by the formula.
            self.dev_rtt_ms = ((1.0 - BETA) * self.dev_rtt_ms + BETA * abs(sample_rtt_ms - self.estimated_rtt_ms))
            self.estimated_rtt_ms = ((1.0 - ALPHA) * self.estimated_rtt_ms + ALPHA * sample_rtt_ms)
        self.timeout_interval_ms = min(MAX_TIMEOUT_MS, max(MIN_TIMEOUT_MS, self.estimated_rtt_ms + K_FACTOR * self.dev_rtt_ms),)
    def _receiver_loop(self, buffer: bytes = b"") -> None:
        assert self.sock is not None
        try:
            while not self.stop_event.is_set():
                while b"\n" in buffer:
                    raw_line, buffer = buffer.split(b"\n", 1)
                    line = raw_line.decode("utf-8", errors="replace").strip()
                    if line:
                        self._handle_server_line(line)
                    if self.server_error:
                        return
                chunk = self.sock.recv(4096)
                if not chunk:
                    break
                buffer += chunk
                if len(buffer) > 65536:
                    self.server_error = "Server message too large."
                    return
        except OSError as exc:
            if not self.stop_event.is_set():
                self.server_error = str(exc)
        finally:
            self.receiver_done.set()

    def _check_connection(self) -> None:
        if self.server_error:
            raise RuntimeError(self.server_error)
        if self.receiver_done.is_set():
            raise ConnectionError("Server disconnected before completion.")

    def _handle_server_line(self, line: str) -> None:
        parts = line.split(" ", 1)
        command = parts[0]
        if command == "PONG" and len(parts) == 2:
            tokens = parts[1].split()
            if len(tokens) != 2:
                return
            try:
                seq, attempt = int(tokens[0]), int(tokens[1])
            except ValueError:
                return
            if seq < 1 or attempt < 1:
                return
            received_at = time.monotonic()
            with self.lock:
                if seq in self.completed:
                    return  # Duplicate or too-late response.
                state = self.in_flight.get(seq)
                if state is None or attempt > state.attempt:
                    return
                self.in_flight.pop(seq)
                state.status = "SUCCESS"
                self.completed[seq] = state
                if attempt == state.attempt == 1:
                    sample_rtt_ms = (received_at - state.sent_time) * 1000.0
                    self._update_rtt_karn(seq, attempt, sample_rtt_ms)
                    print(f"[PONG] seq={seq} attempt={attempt} RTT={sample_rtt_ms:.2f}ms " f"Est={self.estimated_rtt_ms:.2f}ms Dev={self.dev_rtt_ms:.2f}ms " f"TO={self.timeout_interval_ms:.2f}ms InFlight={len(self.in_flight)}")
                else:
                    # All retransmitted sequences are successful but excluded from RTT estimation.
                    print(f"[PONG-RETRY-OK] seq={seq} pong_attempt={attempt} " f"current_attempt={state.attempt} (RTT sample skipped)")
        elif command == "STATS_OK" and len(parts) == 2:
            if parts[1].strip() == self.session_id:
                self.stats_ack_event.set()
        elif command == "ERROR":
            self.server_error = line
            print(f"[SERVER ERROR] {line}")
    def _prune_timeout_groups(self) -> None:
        """Forget a timeout cohort only when no pending attempt uses that value."""
        self.backed_off_timeouts.intersection_update(state.attempt_timeout_ms for state in self.in_flight.values())

    def _apply_timeout_backoff(self, timed_out_states: List[PingState]) -> float:
        """Double once per outstanding timeout value, across polling iterations."""
        timeout_groups = {state.attempt_timeout_ms for state in timed_out_states}
        for timeout_value in timeout_groups - self.backed_off_timeouts:
            self.timeout_interval_ms = min(MAX_TIMEOUT_MS, self.timeout_interval_ms * 2.0)
            self.backed_off_timeouts.add(timeout_value)
        return self.timeout_interval_ms

    def _compute_stats(self) -> dict:
        successful = sum(state.status == "SUCCESS" for state in self.completed.values())
        lost = self.total_pings - successful
        packet_loss_rate = (lost / self.total_pings) * 100.0
        samples_sorted = sorted(self.valid_rtt_samples, key=lambda item: item[0])
        values = [sample for _, sample in samples_sorted]
        if values:
            avg_rtt, min_rtt, max_rtt = sum(values) / len(values), min(values), max(values)
        else:
            avg_rtt = min_rtt = max_rtt = None
        jitter = None
        if len(values) >= 2:
            jitter = sum(abs(values[index] - values[index - 1]) for index in range(1, len(values))) / (len(values) - 1)
        return {"client_id": self.client_id, "session_id": self.session_id, "total_pings": self.total_pings, "successful_pings": successful, "lost_pings": lost, "total_attempts": self.total_attempts, "retransmissions": self.retransmissions, "packet_loss_rate": round(packet_loss_rate, 4), "valid_rtt_samples": len(values), "avg_rtt_ms": round(avg_rtt, 4) if avg_rtt is not None else None, "min_rtt_ms": round(min_rtt, 4) if min_rtt is not None else None, "max_rtt_ms": round(max_rtt, 4) if max_rtt is not None else None, "jitter_ms": round(jitter, 4) if jitter is not None else None, "estimated_rtt_ms": (round(self.estimated_rtt_ms, 4) if self.estimated_rtt_ms is not None else None), "dev_rtt_ms": (round(self.dev_rtt_ms, 4) if self.dev_rtt_ms is not None else None), "timeout_ms": round(self.timeout_interval_ms, 4),}
    def run(self) -> dict:
        self.sock = socket.create_connection((self.host, self.port), timeout=10.0)
        receiver = None
        try:
            self._send_line(f"HELLO {self.client_id}")
            buffer = b""
            deadline = time.monotonic() + 10.0
            while b"\n" not in buffer:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Timed out waiting for WELCOME.")
                self.sock.settimeout(remaining)
                chunk = self.sock.recv(4096)
                if not chunk:
                    raise ConnectionError("Connection closed before WELCOME.")
                buffer += chunk
                if len(buffer) > 65536:
                    raise RuntimeError("Handshake message too large.")
            raw_line, buffer = buffer.split(b"\n", 1)
            line = raw_line.decode("utf-8").strip()
            parts = line.split()
            if len(parts) != 3 or parts[0] != "WELCOME" or parts[1] != self.client_id:
                raise RuntimeError(f"Handshake failed: {line}")
            self.session_id = parts[2]
            self.sock.settimeout(None)
            receiver = threading.Thread(target=self._receiver_loop, args=(buffer,), daemon=True)
            receiver.start()
            while True:
                self._check_connection()
                with self.lock:
                    self._prune_timeout_groups()
                    now = time.monotonic()
                    timed_out_seqs = [seq for seq, state in self.in_flight.items() if (now - state.sent_time) * 1000.0 >= state.attempt_timeout_ms]
                    timed_out_states = [self.in_flight[seq] for seq in timed_out_seqs]
                    retry_timeout = self._apply_timeout_backoff(timed_out_states)
                    for seq in timed_out_seqs:
                        state = self.in_flight[seq]
                        if state.attempt <= self.max_retries:
                            state.attempt += 1
                            state.sent_time = time.monotonic()
                            state.attempt_timeout_ms = retry_timeout
                            self.total_attempts += 1
                            self.retransmissions += 1
                            self._send_line(f"PING {state.seq} {state.attempt}")
                            print(f"[RETRY] seq={state.seq} attempt={state.attempt} " f"new_TO={retry_timeout:.2f}ms")
                        else:
                            state.status = "FAILED"
                            self.completed[seq] = self.in_flight.pop(seq)
                            print(f"[FAILED] seq={state.seq} after {self.max_retries + 1} attempts")
                    self._prune_timeout_groups()
                    while (self.next_seq_to_send <= self.total_pings and len(self.in_flight) < self.window_size):
                        seq = self.next_seq_to_send
                        self.next_seq_to_send += 1
                        state = PingState(seq=seq, sent_time=time.monotonic(), attempt_timeout_ms=self.timeout_interval_ms,)
                        self.in_flight[seq] = state
                        self.total_attempts += 1
                        self._send_line(f"PING {seq} 1")
                        print(f"[PING] seq={seq} attempt=1 TO={state.attempt_timeout_ms:.2f}ms InFlight={len(self.in_flight)}")
                    done = self.next_seq_to_send > self.total_pings and not self.in_flight
                if done:
                    break
                time.sleep(0.005)
            stats = self._compute_stats()
            self._check_connection()
            self._send_line("STATS " + json.dumps(stats, separators=(",", ":"), allow_nan=False))
            deadline = time.monotonic() + 5.0
            while not self.stats_ack_event.wait(timeout=0.05):
                if self.stats_ack_event.is_set():
                    break
                self._check_connection()
                if time.monotonic() >= deadline:
                    raise TimeoutError("Timed out waiting for STATS_OK acknowledgement.")
            return stats
        finally:
            self.stop_event.set()
            if self.sock is not None:
                try:
                    self.sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                self.sock.close()
            if receiver is not None:
                receiver.join(timeout=1.0)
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
