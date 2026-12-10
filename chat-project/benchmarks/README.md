# Member 4: benchmarks

These scripts generate real clients and measure the running server using the wire format in `protocols/PROTOCOL.md`. They support WebSocket (`ws`) and REST + Server-Sent Events (`sse`). They do not benchmark `mock_server.py`.

## Install

From the project root:

```bash
python -m pip install -r requirements.txt
python -m pip install -r benchmarks/requirements.txt
```

If the account routes from Member 3 are installed, benchmarks register unique test users (or log them in if they already exist). Without those routes, they use the standalone server's username-based demo authentication. Run against an isolated test database if benchmark data should not remain in the project database.

## Run against the real server

Start the server in terminal 1:

```bash
cd server
python main.py
```

In terminal 2, from the project root:

```bash
python benchmarks/latency.py --base http://127.0.0.1:8000 --proto both -n 200
python benchmarks/scalability.py --base http://127.0.0.1:8000 --proto ws --clients 5 10 25 50 -m 20
python benchmarks/protocol_compare.py --base http://127.0.0.1:8000 -n 200 --clients 20 -m 20
```

Use `http://<laptop-LAN-IP>:8000` instead of `127.0.0.1` when you want to include Wi-Fi and phone-network effects. Each latency/scalability run prints a Markdown table and saves a CSV under `benchmarks/results/` by default. Custom CSV output paths can be supplied with `--out`.

## Measurements

| Script | Measurements |
|---|---|
| `latency.py` | Sender-to-recipient delivery latency and ACK round-trip time: mean, median, p95, p99, min, max, message loss, and duplicate deliveries. |
| `scalability.py` | Connection time, throughput, delivery latency, loss, and duplicates for increasing client counts. Clients send to the next client in a ring. |
| `protocol_compare.py` | Runs latency and scalability workloads over both protocols and prints a side-by-side summary. |

## Reporting results

- Run each comparison several times under the same network conditions and report the sample size and median or p95, not only a single average.
- For the Wi-Fi comparison, run from the same device near and then farther from the access point, keeping message count and protocol fixed.
- Include at least three metrics in the design report. Useful choices are delivery p95, throughput, and message loss across client counts; include a WebSocket versus REST+SSE comparison as well.
- Record the server machine, client machine/network, client count, message count, protocol, and run date next to the results.
- Do not use benchmark results from `mock_server.py` in the report.
