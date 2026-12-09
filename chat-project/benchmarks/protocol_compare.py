import argparse
import asyncio
import os

from latency import run_latency
from scalability import run_scalability


async def main(base: str, n: int, clients: int, per_client: int):
    rows = []
    for proto in ("ws", "sse"):
        lat = await run_latency(base, proto, n)
        sc = await run_scalability(base, proto, clients, per_client)
        rows.append((proto, lat, sc))

    print(f"\n| Metric | WebSocket | REST + SSE |")
    print("|---|---|---|")
    ws, sse = rows[0], rows[1]
    line = lambda name, f: print(f"| {name} | {f(ws)} | {f(sse)} |")
    line("Delivery latency, mean (ms)", lambda r: f"{r[1]['delivery']['mean']:.2f}")
    line("Delivery latency, median (ms)", lambda r: f"{r[1]['delivery']['median']:.2f}")
    line("Delivery latency, p95 (ms)", lambda r: f"{r[1]['delivery']['p95']:.2f}")
    line("ACK round trip, mean (ms)", lambda r: f"{r[1]['ack_rtt']['mean']:.2f}")
    line(f"Throughput with {clients} clients (msg/s)", lambda r: f"{r[2]['throughput_msg_s']:.1f}")
    line(f"Lost messages ({clients} clients)", lambda r: str(r[2]["lost"] + r[1]["lost"]))
    line(f"Duplicate deliveries ({clients} clients)", lambda r: str(r[2]["duplicates"] + r[1]["duplicates"]))
    line(f"Mean latency with {clients} clients (ms)", lambda r: f"{r[2]['latency']['mean']:.2f}")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="http://localhost:8000")
    p.add_argument("-n", type=int, default=200)
    p.add_argument("--clients", type=int, default=20)
    p.add_argument("-m", type=int, default=20)
    a = p.parse_args()
    asyncio.run(main(a.base, a.n, a.clients, a.m))
