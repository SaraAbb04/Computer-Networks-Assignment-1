import csv
import os
import socket
import tempfile
import threading
import time
import unittest
from client import RTTMonitorClient, PingState
from server import CSVStorage, run_server, validate_stats_payload
def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]
class ServerTestCase(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.csv_path = os.path.join(self.temp_dir.name, "results.csv")
        self.port = free_port()
        self.stop_event = threading.Event()
        self.server_thread = threading.Thread(target=run_server, args=("127.0.0.1", self.port, 1.0, 5.0, 0.0, self.csv_path), kwargs={"stop_event": self.stop_event}, daemon=True,)
        self.server_thread.start()
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if self.server_thread.is_alive():
                try:
                    with socket.create_connection(("127.0.0.1", self.port), timeout=0.1):
                        break
                except OSError:
                    time.sleep(0.02)
            else:
                self.fail("Server thread stopped before accepting connections.")
        else:
            self.fail("Server did not start listening in time.")
    def tearDown(self):
        self.stop_event.set()
        self.server_thread.join(timeout=2.0)
        self.temp_dir.cleanup()
    def connect(self):
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=2.0)
        sock.settimeout(2.0)
        return sock
    @staticmethod
    def read_line(sock):
        buffer = b""
        while b"\n" not in buffer:
            chunk = sock.recv(1024)
            if not chunk:
                raise RuntimeError("Connection closed before a complete line arrived.")
            buffer += chunk
        line, _ = buffer.split(b"\n", 1)
        return line.decode("utf-8")
class TestTCPMonitor(ServerTestCase):
    def test_ping_before_hello_error(self):
        with self.connect() as sock:
            sock.sendall(b"PING 1 1\n")
            self.assertEqual(self.read_line(sock), "ERROR ERR_PING_BEFORE_HELLO")
    def test_invalid_ping_and_unknown_command(self):
        with self.connect() as sock:
            sock.sendall(b"HELLO test_client\n")
            self.assertTrue(self.read_line(sock).startswith("WELCOME "))
            sock.sendall(b"PING zero 1\n")
            self.assertEqual(self.read_line(sock), "ERROR ERR_INVALID_PING")
            sock.sendall(b"UNKNOWN_CMD foo\n")
            self.assertEqual(self.read_line(sock), "ERROR ERR_UNKNOWN_COMMAND")
    def test_invalid_stats_json_and_schema(self):
        with self.connect() as sock:
            sock.sendall(b"HELLO stats_client\n")
            self.read_line(sock)
            sock.sendall(b"STATS {invalid_json\n")
            self.assertEqual(self.read_line(sock), "ERROR ERR_INVALID_STATS_JSON")
            sock.sendall(b'STATS {"client_id":"x"}\n')
            self.assertEqual(self.read_line(sock), "ERROR ERR_INVALID_STATS_SCHEMA")
    def test_end_to_end_client_session_is_saved_and_acknowledged(self):
        client = RTTMonitorClient(client_id="c1", total_pings=20, host="127.0.0.1", port=self.port, window_size=4,)
        stats = client.run()
        self.assertEqual(stats["total_pings"], 20)
        self.assertEqual(stats["successful_pings"], 20)
        self.assertEqual(stats["lost_pings"], 0)
        with open(self.csv_path, newline="", encoding="utf-8") as file:
            rows = list(csv.DictReader(file))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["client_id"], "c1")
        self.assertEqual(rows[0]["session_id"], stats["session_id"])
    def test_fragmented_and_coalesced_messages(self):
        with self.connect() as sock, sock.makefile("rb") as reader:
            sock.sendall(b"HEL")
            sock.sendall(b"LO c1\nPING 1 1\nPING 2 1\n")
            self.assertTrue(reader.readline().decode().startswith("WELCOME c1 "))
            self.assertEqual({reader.readline().decode().strip(), reader.readline().decode().strip()},
                             {"PONG 1 1", "PONG 2 1"})

    def test_mismatched_stats_client_id_is_rejected(self):
        import json
        with self.connect() as sock:
            sock.sendall(b"HELLO first\n")
            session = self.read_line(sock).split()[2]
            payload = dict(client_id="wrong", session_id=session, total_pings=20,
                           successful_pings=20, lost_pings=0, total_attempts=20,
                           retransmissions=0, packet_loss_rate=0, valid_rtt_samples=20,
                           avg_rtt_ms=10, min_rtt_ms=5, max_rtt_ms=15, jitter_ms=1,
                           estimated_rtt_ms=10, dev_rtt_ms=2, timeout_ms=18)
            sock.sendall(("STATS " + json.dumps(payload) + "\n").encode())
            self.assertEqual(self.read_line(sock), "ERROR ERR_CLIENT_MISMATCH")
            with open(self.csv_path, newline="", encoding="utf-8") as file:
                self.assertEqual(list(csv.DictReader(file)), [])

    def test_duplicate_hello_is_rejected(self):
        with self.connect() as sock:
            sock.sendall(b"HELLO first\n")
            self.assertTrue(self.read_line(sock).startswith("WELCOME "))
            sock.sendall(b"HELLO second\n")
            self.assertEqual(self.read_line(sock), "ERROR ERR_INVALID_HELLO")
class TestClientAlgorithms(unittest.TestCase):
    def make_client(self):
        return RTTMonitorClient("unit_test", 20, initial_timeout_ms=100.0)
    def test_backoff_is_applied_once_per_distinct_timeout_value(self):
        client = self.make_client()
        states = [PingState(seq=1, attempt_timeout_ms=100.0), PingState(seq=2, attempt_timeout_ms=100.0), PingState(seq=3, attempt_timeout_ms=200.0),]
        new_timeout = client._apply_timeout_backoff(states)
        self.assertEqual(new_timeout, 400.0)
    def test_staggered_timeouts_do_not_backoff_twice(self):
        client = self.make_client()
        first = PingState(seq=1, attempt_timeout_ms=100.0)
        second = PingState(seq=2, attempt_timeout_ms=100.0)
        client.in_flight = {1: first, 2: second}
        self.assertEqual(client._apply_timeout_backoff([first]), 200.0)
        first.attempt_timeout_ms = 200.0
        client._prune_timeout_groups()
        self.assertEqual(client._apply_timeout_backoff([second]), 200.0)
        second.attempt_timeout_ms = 200.0
        client._prune_timeout_groups()
        self.assertEqual(client._apply_timeout_backoff([first, second]), 400.0)

    def test_matching_retry_before_rtt_sample_does_not_crash(self):
        client = self.make_client()
        client.in_flight[1] = PingState(seq=1, attempt=2, sent_time=time.monotonic())
        client._handle_server_line("PONG 1 2")
        self.assertEqual(client.completed[1].status, "SUCCESS")
        self.assertIsNone(client.estimated_rtt_ms)
        self.assertEqual(client.valid_rtt_samples, [])

    def test_jitter_order_and_empty_samples(self):
        client = self.make_client()
        self.assertIsNone(client._compute_stats()["jitter_ms"])
        client.valid_rtt_samples = [(3, 40.0), (1, 10.0), (2, 30.0)]
        self.assertEqual(client._compute_stats()["jitter_ms"], 15.0)

    def test_karn_excludes_retransmitted_attempts(self):
        client = self.make_client()
        client._update_rtt_karn(seq=1, attempt=2, sample_rtt_ms=80.0)
        self.assertEqual(client.valid_rtt_samples, [])
        self.assertIsNone(client.estimated_rtt_ms)
        client._update_rtt_karn(seq=2, attempt=1, sample_rtt_ms=40.0)
        self.assertEqual(client.valid_rtt_samples, [(2, 40.0)])
        self.assertEqual(client.estimated_rtt_ms, 40.0)
        self.assertEqual(client.dev_rtt_ms, 20.0)
    def test_late_response_does_not_create_rtt_sample(self):
        client = self.make_client()
        client.in_flight[7] = PingState(seq=7, attempt=2, sent_time=time.monotonic(), attempt_timeout_ms=200.0)
        client._handle_server_line("PONG 7 1")
        self.assertEqual(client.completed[7].status, "SUCCESS")
        self.assertEqual(client.valid_rtt_samples, [])
        client._handle_server_line("PONG 7 2")
        self.assertEqual(len(client.completed), 1)
    def test_stats_payload_validation_rejects_bad_types_and_nan(self):
        payload = {"client_id": "c1", "session_id": "session1", "total_pings": 20, "successful_pings": 20, "lost_pings": 0, "total_attempts": 20, "retransmissions": 0, "packet_loss_rate": 0.0, "valid_rtt_samples": 20, "avg_rtt_ms": 10.0, "min_rtt_ms": 5.0, "max_rtt_ms": 15.0, "jitter_ms": 1.0, "estimated_rtt_ms": 10.0, "dev_rtt_ms": 2.0, "timeout_ms": 18.0,}
        self.assertTrue(validate_stats_payload(payload))
        invalid_type = dict(payload, total_pings=True)
        self.assertFalse(validate_stats_payload(invalid_type))
        invalid_number = dict(payload, avg_rtt_ms=float("nan"))
        self.assertFalse(validate_stats_payload(invalid_number))
        invalid_counts = dict(payload, successful_pings=19)
        self.assertFalse(validate_stats_payload(invalid_counts))
    def test_csv_storage_rejects_duplicate_session(self):
        with tempfile.TemporaryDirectory() as directory:
            storage = CSVStorage(os.path.join(directory, "stats.csv"))
            stats = {"client_id": "c1", "session_id": "same-session", "total_pings": 20, "successful_pings": 20, "lost_pings": 0, "total_attempts": 20, "retransmissions": 0, "packet_loss_rate": 0.0, "valid_rtt_samples": 20, "avg_rtt_ms": 10.0, "min_rtt_ms": 5.0, "max_rtt_ms": 15.0, "jitter_ms": 1.0, "estimated_rtt_ms": 10.0, "dev_rtt_ms": 2.0, "timeout_ms": 18.0,}
            self.assertEqual(storage.append_stats(stats), (True, "OK"))
            self.assertEqual(storage.append_stats(stats), (False, "ERR_DUPLICATE_SESSION"))
if __name__ == "__main__":
    unittest.main()