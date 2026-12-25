import socket
import tempfile
import threading
import time
import unittest
from client import RTTMonitorClient
from server import run_server
def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]
    
class TestTCPMonitor(unittest.TestCase):
    def test_ping_before_hello_error(self):
        port = free_port()
        with tempfile.NamedTemporaryFile(suffix=".csv") as tmp:
            t = threading.Thread(target=run_server, args=("127.0.0.1", port, 1.0, 5.0, 0.0, tmp.name), daemon=True,)
            t.start()
            time.sleep(0.1)
            with socket.create_connection(("127.0.0.1", port), timeout=3.0) as sock:
                sock.sendall(b"PING 1 1\n")
                resp = sock.recv(1024).decode("utf-8")
                self.assertTrue(resp.startswith("ERROR "))
    def test_end_to_end_client_session(self):
        port = free_port()
        with tempfile.NamedTemporaryFile(suffix=".csv") as tmp:
            t = threading.Thread(target=run_server, args=("127.0.0.1", port, 2.0, 10.0, 0.0, tmp.name), daemon=True,)
            t.start()
            time.sleep(0.1)
            client = RTTMonitorClient(client_id="c1", total_pings=20, host="127.0.0.1", port=port, window_size=4,)
            stats = client.run()
            self.assertEqual(stats["total_pings"], 20)
            self.assertEqual(stats["successful_pings"], 20)
            self.assertEqual(stats["lost_pings"], 0)
if __name__ == "__main__":
    unittest.main()