# Benchmarks

Scripts that measure the performance of the messaging system. They act like real clients:
they register, log in, open a WebSocket or REST+SSE connection, and send messages.
Same contract as `docs/API_CONTRACT.md`.

## Install

```bash
pip install -r benchmarks/requirements.txt
```

## Run against the REAL server

```bash
# terminal 1
cd server && python main.py

# terminal 2 (use the LAN IP to include Wi-Fi effects, localhost to measure the software only)
cd benchmarks
python latency.py          --base http://<server-ip>:8000 --proto both -n 200
python scalability.py      --base http://<server-ip>:8000 --proto ws  --clients 5 10 25 50 -m 20
python protocol_compare.py --base http://<server-ip>:8000 -n 200 --clients 20
```

Each script prints a Markdown table (paste it into the design document) and saves a CSV in
`benchmarks/results/`.

## What each script measures

| Script | Metric | Notes |
|---|---|---|
| `latency.py` | one-way delivery latency, ACK round trip | A sends N messages to B; mean, median, p95, p99, min, max |
| `scalability.py` | latency, throughput, **loss**, **duplicates** vs number of clients | clients send in a ring (i -> i+1) |
| `protocol_compare.py` | WebSocket vs REST+SSE side by side | runs both of the above for both protocols |

## Important notes

* Delivery latency uses one clock (sender and receiver are in the same Python process),
  so it is accurate even over Wi-Fi: the traffic still crosses the real network to the server
  when `--base` is the server's LAN IP.
* To measure **near vs far from the access point**, run `latency.py` from a laptop placed
  near and then far from the router.
* `mock_server.py` is a stand-in implementing the contract so the client and benchmarks can be
  developed early. **Do not report numbers measured against it.**
