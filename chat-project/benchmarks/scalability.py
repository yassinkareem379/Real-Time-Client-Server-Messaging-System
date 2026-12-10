import argparse
import asyncio
import csv
import os
import time
import uuid

from common import BenchClient, summarize, wait_until


async def run_scalability(base: str, proto: str, n_clients: int, per_client: int = 20, interval: float = 0.05) -> dict:
    if n_clients < 1 or per_client < 1:
        raise ValueError("clients and messages per client must be positive")
    tag = uuid.uuid4().hex[:8]
    clients = [BenchClient(base, f"sc_{tag}_{proto}_{i}", proto) for i in range(n_clients)]

    t0 = time.perf_counter()
    results = await asyncio.gather(*(c.start() for c in clients), return_exceptions=True)
    failed = [r for r in results if isinstance(r, Exception)]
    connect_s = time.perf_counter() - t0
    live = [c for c, r in zip(clients, results) if not isinstance(r, Exception)]
    try:
        if not live:
            return {"proto": proto, "clients": n_clients, "connected": 0, "connect_failures": len(failed),
                    "connect_s": connect_s, "expected": 0, "delivered": 0, "lost": 0, "duplicates": 0,
                    "throughput_msg_s": 0.0, "latency": summarize([])}
        async def sender(i: int, c: BenchClient):
            target = live[(i + 1) % len(live)].name
            ids = []
            for _ in range(per_client):
                ids.append(await c.send(target))
                await asyncio.sleep(interval)
            return ids

        t_send = time.perf_counter()
        sent = await asyncio.gather(*(sender(i, c) for i, c in enumerate(live)))
        sent_by = {live[i].name: ids for i, ids in enumerate(sent)}
        expected = sum(len(v) for v in sent_by.values())

        def delivered_count():
            return sum(len(c.recv_at) for c in live)

        await wait_until(lambda: delivered_count() >= expected, timeout=15)
        elapsed = time.perf_counter() - t_send

        latencies = []
        for i, ids in enumerate(sent):
            receiver = live[(i + 1) % len(live)]
            for mid in ids:
                if mid in receiver.recv_at:
                    latencies.append((receiver.recv_at[mid] - live[i].sent_at[mid]) * 1000)
        delivered = len(latencies)
        return {
            "proto": proto, "clients": n_clients, "connected": len(live), "connect_failures": len(failed),
            "connect_s": connect_s, "expected": expected, "delivered": delivered,
            "lost": expected - delivered, "duplicates": sum(c.duplicates for c in live),
            "throughput_msg_s": delivered / elapsed if elapsed else 0.0, "latency": summarize(latencies),
        }
    finally:
        await asyncio.gather(*(c.stop() for c in clients), return_exceptions=True)


def print_table(rows: list[dict]):
    print("\n| proto | clients | connect (s) | delivered/expected | lost | dup | msg/s | mean (ms) | p95 (ms) | max (ms) |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    for r in rows:
        L = r["latency"]
        print(f"| {r['proto']} | {r['clients']} | {r['connect_s']:.2f} | {r['delivered']}/{r['expected']} | {r['lost']} | "
              f"{r['duplicates']} | {r['throughput_msg_s']:.1f} | {L['mean']:.2f} | {L['p95']:.2f} | {L['max']:.2f} |")


def save_csv(rows: list[dict], path: str):
    parent = os.path.dirname(path)
    if parent: os.makedirs(parent, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["proto", "clients", "connect_s", "expected", "delivered", "lost", "duplicates",
                    "throughput_msg_s", "mean_ms", "p95_ms", "max_ms"])
        for r in rows:
            L = r["latency"]
            w.writerow([r["proto"], r["clients"], f"{r['connect_s']:.3f}", r["expected"], r["delivered"], r["lost"],
                        r["duplicates"], f"{r['throughput_msg_s']:.2f}", f"{L['mean']:.3f}", f"{L['p95']:.3f}", f"{L['max']:.3f}"])


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="http://localhost:8000")
    p.add_argument("--proto", choices=["ws", "sse"], default="ws")
    p.add_argument("--clients", type=int, nargs="+", default=[5, 10, 25, 50])
    p.add_argument("-m", type=int, default=20, help="messages per client")
    p.add_argument("--interval", type=float, default=0.05)
    p.add_argument("--out", default=os.path.join(os.path.dirname(__file__), "results", "scalability.csv"))
    args = p.parse_args()

    async def main():
        rows = []
        for n in args.clients:
            print(f"running {n} clients over {args.proto} ...", flush=True)
            rows.append(await run_scalability(args.base, args.proto, n, args.m, args.interval))
        print_table(rows)
        save_csv(rows, args.out)
        print(f"\nSaved {args.out}")

    asyncio.run(main())
