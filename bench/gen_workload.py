"""Generate the benchmark dataset: tenants and seeded session arrivals.

    uv run python bench/gen_workload.py            # rewrites bench/dataset/

The output is checked in. Re-running with the same arguments reproduces the
files byte for byte (fixed seed, no wall-clock input).
"""

from __future__ import annotations

import argparse
import json
import math
import random
from pathlib import Path

OUT = Path(__file__).parent / "dataset"


def tenant_shares(n: int, exponent: float) -> list[float]:
    raw = [1.0 / (rank ** exponent) for rank in range(1, n + 1)]
    total = sum(raw)
    return [r / total for r in raw]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--seed", type=int, default=20261208)
    ap.add_argument("--tenants", type=int, default=20)
    ap.add_argument("--zipf", type=float, default=0.9, help="skew of the tenant traffic mix")
    ap.add_argument("--rate", type=float, default=175.0, help="steady arrival rate, sessions/s")
    ap.add_argument("--duration", type=float, default=170.0)
    ap.add_argument("--ramp", type=float, default=5.0, help="linear ramp-up at the start, seconds")
    ap.add_argument("--headroom", type=float, default=1.6, help="provisioned rate / expected rate")
    ap.add_argument("--noisy-rank", type=int, default=3, help="traffic rank of the tenant that floods")
    ap.add_argument("--noisy-factor", type=float, default=20.0)
    ap.add_argument("--noisy-duration", type=float, default=30.0)
    args = ap.parse_args()

    rng = random.Random(args.seed)
    shares = tenant_shares(args.tenants, args.zipf)
    tenants = []
    for rank, share in enumerate(shares, start=1):
        rate_limit = round(max(3.0, args.headroom * share * args.rate), 2)
        tenants.append({
            "tenant_id": f"tenant-{rank:02d}",
            "rate_limit_rps": rate_limit,
            "burst": round(2 * rate_limit, 2),
            "max_concurrency": math.ceil(rate_limit * 8),
            "max_queued": max(4, math.ceil(rate_limit * 2)),
            "weight": rate_limit,
        })
    ids = [t["tenant_id"] for t in tenants]

    def session(index: int, t: float, tenant: str, prefix: str) -> dict[str, object]:
        max_tokens = int(min(800, max(16, rng.lognormvariate(math.log(160), 0.6))))
        return {
            "id": f"{prefix}{index:06d}",
            "t": round(t, 4),
            "tenant": tenant,
            "max_tokens": max_tokens,
            # uniform draws used by scenarios to pick client behaviours
            "u": round(rng.random(), 5),
            "k": rng.randint(1, 10),
        }

    # Base traffic: Poisson arrivals, thinned during the ramp.
    base, t, index = [], 0.0, 0
    while True:
        t += rng.expovariate(args.rate)
        if t >= args.duration:
            break
        if t < args.ramp and rng.random() > t / args.ramp:
            continue
        base.append(session(index, t, rng.choices(ids, weights=shares)[0], "s"))
        index += 1

    # Extra traffic from one tenant: (factor - 1) x its normal rate, times relative to 0.
    noisy = ids[args.noisy_rank - 1]
    extra_rate = (args.noisy_factor - 1.0) * shares[args.noisy_rank - 1] * args.rate
    extra, t, index = [], 0.0, 0
    while True:
        t += rng.expovariate(extra_rate)
        if t >= args.noisy_duration:
            break
        extra.append(session(index, t, noisy, "n"))
        index += 1

    OUT.mkdir(parents=True, exist_ok=True)
    meta = {
        "generator": "bench/gen_workload.py",
        "args": vars(args),
        "tenant_shares": {tid: round(s, 5) for tid, s in zip(ids, shares, strict=True)},
        "noisy_tenant": noisy,
        "base_sessions": len(base),
        "noisy_extra_sessions": len(extra),
        "fields": {
            "id": "session id", "t": "arrival time, seconds from run start", "tenant": "tenant id",
            "max_tokens": "requested output tokens (8 tokens per streamed chunk)",
            "u": "uniform draw in [0,1) used to assign client behaviour",
            "k": "chunks after which a cancelling client disconnects",
        },
    }
    (OUT / "tenants.json").write_text(json.dumps({"meta": meta, "tenants": tenants}, indent=2) + "\n")
    for name, rows in (("workload_base.jsonl", base), ("workload_noisy_extra.jsonl", extra)):
        with (OUT / name).open("w") as fh:
            for row in rows:
                fh.write(json.dumps(row, separators=(",", ":")) + "\n")
    print(f"wrote {len(tenants)} tenants, {len(base)} base sessions, {len(extra)} extra sessions to {OUT}")


if __name__ == "__main__":
    main()
