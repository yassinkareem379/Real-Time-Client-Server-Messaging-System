import argparse
import asyncio
import csv
import os
import time
import uuid

from common import BenchClient, summarize, wait_until


async def run_latency(base: str, proto: str, n: int = 200, interval: float = 0.02) -> dict:
    tag = uuid.uuid4().hex[:8]
    a, b = BenchClient(base, f"lat_a_{tag}_{proto}", proto), BenchClient(base, f"lat_b_{tag}_{proto}", proto)
    await asyncio.gather(a.start(), b.start())
    try:
        ids = []
        for _ in range(n):
            ids.append(await a.send(b.name, "ping"))
            await asyncio.sleep(interval)
        await wait_until(lambda: all(i in b.recv_at and i in a.ack_at for i in ids), timeout=10)
        delivery = [(b.recv_at[i] - a.sent_at[i]) * 1000 for i in ids if i in b.recv_at]
        rtt = [(a.ack_at[i] - a.sent_at[i]) * 1000 for i in ids if i in a.ack_at]
        return {
            "proto": proto, "sent": n, "delivered": len(delivery),
            "lost": n - len(delivery), "duplicates": b.duplicates,
            "delivery": summarize(delivery), "ack_rtt": summarize(rtt),
        }
    finally:
        await asyncio.gather(a.stop(), b.stop())


def print_result(r: dict):
    d, k = r["delivery"], r["ack_rtt"]
    print(f"\n[{r['proto'].upper()}] sent={r['sent']} delivered={r['delivered']} lost={r['lost']} dup={r['duplicates']}")
    print("| metric | mean | median | p95 | p99 | min | max |")
    print("|---|---|---|---|---|---|---|")
    for name, s in (("delivery (ms)", d), ("ACK RTT (ms)", k)):
        print(f"| {name} | {s['mean']:.2f} | {s['median']:.2f} | {s['p95']:.2f} | {s['p99']:.2f} | {s['min']:.2f} | {s['max']:.2f} |")


def save_csv(results: list[dict], path: str):
    parent = os.path.dirname(path)
    if parent: os.makedirs(parent, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["proto", "metric", "n", "mean_ms", "median_ms", "p95_ms", "p99_ms", "min_ms", "max_ms", "lost", "duplicates"])
        for r in results:
            for metric in ("delivery", "ack_rtt"):
                s = r[metric]
                w.writerow([r["proto"], metric, s["n"], f"{s['mean']:.3f}", f"{s['median']:.3f}", f"{s['p95']:.3f}",
                            f"{s['p99']:.3f}", f"{s['min']:.3f}", f"{s['max']:.3f}", r["lost"], r["duplicates"]])


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="http://localhost:8000")
    p.add_argument("--proto", choices=["ws", "sse", "both"], default="both")
    p.add_argument("-n", type=int, default=200, help="messages per protocol")
    p.add_argument("--interval", type=float, default=0.02, help="seconds between messages")
    p.add_argument("--out", default=os.path.join(os.path.dirname(__file__), "results", "latency.csv"))
    args = p.parse_args()

    async def main():
        results = []
        for proto in (["ws", "sse"] if args.proto == "both" else [args.proto]):
            r = await run_latency(args.base, proto, args.n, args.interval)
            print_result(r)
            results.append(r)
        save_csv(results, args.out)
        print(f"\nSaved {args.out}")

    asyncio.run(main())
