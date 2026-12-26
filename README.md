# TCP RTT Monitor – Advanced Version

A comprehensive Round-Trip Time (**RTT**) measurement, estimation, and monitoring system built over **TCP** using Python Socket Programming. This project implements a multi-threaded TCP server capable of simulating network delay and packet loss, a window-based TCP client featuring **Karn's Algorithm** and exponential backoff, and a real-time graphical dashboard for analyzing client session metrics.

## Project Structure

```text
.
├── server.py             # Multi-threaded TCP server, network simulation, and thread-safe CSV logging
├── client.py             # Window-based TCP client, RTT estimation, Karn's algorithm, and stats reporting
├── dashboard.py          # Live Tkinter + Matplotlib GUI dashboard for visualizing results.csv
├── run_experiments.py    # Automated test runner for the 7 required evaluation scenarios
├── results.csv            # CSV log storing finalized client session statistics
├── experiment_results.csv # Session statistics from the seven evaluation scenarios
├── experiment_summary.csv # Session statistics + elapsed time and experiment settings
├── experiment_log.txt     # Recorded console evidence and trace excerpts
├── report.pdf             # Persian experimental report
├── CN-CHW1.pdf            # Original assignment specification
├── tests/
│   ├── test_protocol.py   # Automated unit and integration tests
│   └── test_dashboard.py  # Headless metric and chart tests
└── README.md              # Project documentation and usage guide
```

## Prerequisites

* **Python 3.9+**
* **Matplotlib** (required only for rendering bar charts in `dashboard.py`; all core networking and dashboard table components rely solely on the Python standard library):
  ```bash
  pip install matplotlib
  ```

## Usage & Configuration

### 1. Running the TCP Server (`server.py`)

The server listens for incoming TCP connections and spawns an independent thread per client session, plus worker threads per `PING` request to support out-of-order responses.

```bash
python server.py --host 127.0.0.1 --port 5000 --min-delay 10 --max-delay 100 --drop-rate 0.15 --csv results.csv
```

* `--host`: IP address to bind the server socket to (default: `127.0.0.1`).
* `--port`: TCP port number to listen on (default: `5000`).
* `--csv`: Path to the output CSV file for storing session statistics (default: `results.csv`).

### 2. Configuring Network Delay & Drop Rate

The server simulates varying network conditions at the application layer using three parameters:

* `--min-delay <ms>`: Minimum artificial response delay in milliseconds (e.g., `10`).
* `--max-delay <ms>`: Maximum artificial response delay in milliseconds (e.g., `100`). For each incoming `PING`, the server sleeps for a uniform random duration between `min-delay` and `max-delay`.
* `--drop-rate <0.0..1.0>`: Probability of artificially dropping a `PONG` response (e.g., `0.15` corresponds to a 15% response drop rate).

### 3. Running the TCP Client (`client.py`)

After completing the `HELLO` / `WELCOME` handshake, the client transmits `PING` requests concurrently using a sliding/in-flight transmission window, tracks per-request timeouts independently, and sends a final single-line JSON `STATS` summary upon completion.

```bash
python client.py cl1 100 --window 4 --max-retries 3 --host 127.0.0.1 --port 5000
```

* **Client ID (`client_id`)**: First positional argument; a custom non-empty string without spaces (e.g., `cl1`).
* **Request Count (`total_pings`)**: Second positional argument; total number of unique `PING` requests to send. Must be at least `20` (e.g., `100`).
* **Window Size (`--window`)**: Maximum number of unacknowledged (`in-flight`) `PING` requests allowed concurrently (default: `4`).
* **Max Retransmissions (`--max-retries`)**: Maximum number of retry attempts per `PING` upon timeout before marking the request as lost (default: `3`).
* `--initial-timeout <ms>`: Initial `TimeoutInterval` in milliseconds used prior to receiving the first valid RTT sample (default: `500.0`).
* `--host` / `--port`: Target server address and port (defaults: `127.0.0.1` and `5000`).

### 4. Running the Dashboard (`dashboard.py`)

The dashboard periodically reloads `results.csv` without requiring a restart and displays all 16 CSV fields in a scrollable table, mean available session jitter, client ID filtering, sorting by average RTT, and comparative bar charts for Average RTT and Packet Loss Rate. Missing RTT values appear as N/A rather than zero.

```bash
python dashboard.py --csv results.csv --refresh-ms 2000
# View recorded experiments without starting the server:
python dashboard.py --csv experiment_results.csv
```

* `--csv`: Path to the CSV file to monitor (default: `results.csv`).
* `--refresh-ms`: Auto-refresh interval in milliseconds (default: `2000`).

### 5. Running Automated Tests & Evaluation Scenarios

```bash
# Run protocol and end-to-end unit tests
python -m unittest discover -s tests -v

# Execute all 7 required evaluation scenarios automatically
python run_experiments.py --output experiment_output/experiment_results.csv --log-dir experiment_output/traces
```

## RTT Estimation, Karn's Algorithm & Exponential Backoff

1. **Sample RTT Measurement (`SampleRTT`)**:
   For each acknowledged request, the elapsed time between transmission and reception is measured in milliseconds:
   $$\text{SampleRTT} = (t_{\text{recv}} - t_{\text{send}}) \times 1000$$

2. **Initialization (First Valid Sample)**:
   $$\text{EstimatedRTT} = \text{SampleRTT}$$
   $$\text{DevRTT} = \frac{\text{SampleRTT}}{2}$$

3. **Exponential Moving Average Updates** (using standard constants $\alpha = 0.125$, $\beta = 0.25$, and $K = 4$):
   The deviation is updated using the previous `EstimatedRTT`, then `EstimatedRTT` is updated:
   $$\text{DevRTT} = (1 - \beta)\,\text{DevRTT} + \beta\,\left|\text{SampleRTT} - \text{EstimatedRTT}_{old}\right|$$
   $$\text{EstimatedRTT}_{new} = (1 - \alpha)\,\text{EstimatedRTT}_{old} + \alpha\,\text{SampleRTT}$$
   $$\text{TimeoutInterval} = \text{EstimatedRTT} + K \times \text{DevRTT}$$

4. **Karn's Algorithm & Exponential Backoff**:
   * **Ambiguity Elimination**: Any `PING` that experiences at least one timeout (`attempt > 1`) is excluded from updating `EstimatedRTT`, `DevRTT`, and summary RTT statistics (`avg_rtt_ms`, `min_rtt_ms`, `max_rtt_ms`, `jitter_ms`).
   * **Timer Backoff**: At the moment a request is sent, its current `TimeoutInterval` is stored with that request. The global interval is doubled only once per outstanding group sharing the same stored timeout value, even if its members expire in separate polling iterations. Once no pending attempt uses that value, the group can be forgotten. Distinct timeout-value groups each trigger one doubling. A later valid first-attempt RTT sample recalculates the interval using the RTT formula. This implementation preserves the original 50 ms lower bound on estimated timeout and 10,000 ms upper bound on estimated timeout/backoff; initial timeout is configurable. Verify these implementation bounds against the lecture slides.
   * **Late & Duplicate Responses**: If a delayed `PONG` from an earlier attempt arrives before the request exhausts all retries, the request is marked successful without recording an RTT sample. Responses for already completed requests, duplicate responses, and responses claiming a future attempt are ignored.

## Protocol Error Codes (`ERROR <error_code>`)

When the server receives a malformed, out-of-state, or invalid message, it responds with `ERROR <error_code>\n`:

| Error Code | Description & Cause |
| :--- | :--- |
| `ERR_INVALID_HELLO` | The `HELLO` command is missing a client ID, is empty, contains whitespace characters, or is repeated within the same connection. |
| `ERR_PING_BEFORE_HELLO` | The client sent a `PING` request before completing the `HELLO` / `WELCOME` handshake. |
| `ERR_INVALID_PING` | The `PING` message does not match `PING <sequence_number> <attempt>` or uses non-integer / `< 1` values. |
| `ERR_STATS_BEFORE_HELLO` | The client sent a `STATS` message before completing the handshake. |
| `ERR_INVALID_STATS_JSON` | The payload following `STATS` is not valid single-line JSON. |
| `ERR_INVALID_STATS_SCHEMA` | The JSON object in `STATS` is missing required telemetry fields or has invalid field types. |
| `ERR_SESSION_MISMATCH` | The `session_id` inside the `STATS` JSON payload does not match the active connection's assigned session ID. |
| `ERR_DUPLICATE_SESSION` | Statistics for this `session_id` have already been recorded in `results.csv` (prevents duplicate entries). |
| `ERR_CLIENT_MISMATCH` | The STATS client ID differs from the HELLO identity. |
| `ERR_INVALID_ENCODING` | Message is not valid UTF-8. |
| `ERR_MESSAGE_TOO_LARGE` | Message exceeds 64 KiB; the server closes the connection. |
| `ERR_STORAGE` | The server could not write session statistics. |
| `ERR_UNKNOWN_COMMAND` | The command keyword is not recognized by the protocol (`HELLO`, `PING`, or `STATS`). |

## Evaluation output

`run_experiments.py` runs the seven scenarios listed in the assignment. It prints per-client elapsed time, average RTT, retransmissions, and final packet-loss rate. The server writes the complete session statistics to the output CSV and the runner also writes `experiment_summary.csv` beside it, including elapsed time, window size, scenario and initial timeout. Existing files are protected unless `--overwrite` is explicitly supplied. Use `--log-dir` to save detailed client traces. The report and checked-in evidence describe one actual randomized execution; each run can yield different timings and losses.

```bash
python run_experiments.py --output experiment_output/experiment_results.csv --log-dir experiment_output/traces
```

The automated tests use a stoppable server instance and temporary CSV files, so they do not overwrite the project's `results.csv`.

The dashboard charts in the report are rendered from the actual CSV values. Capture a real screenshot of the running Tkinter dashboard on your own machine before final delivery if a graphical display was unavailable during the experiments.
