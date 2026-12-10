"""Command-line interface for phosphogypsum fluidized-bed alignment diagnostics and API."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import time
import tracemalloc
from typing import Any, Sequence

from phospho_roaster.gypsum_feed_win import FeedWindowPolicy, GypsumFeedWindowService
from phospho_roaster.http_api import create_http_server
from phospho_roaster.pipeline import PhosphoRoasterPipeline
from phospho_roaster.roast_equiv_probe import RoastEquivProbeService


def _default_sample_paths() -> list[Path]:
    project_root = Path(__file__).resolve().parents[2]
    sample_dir = project_root / "sample_data"
    candidates = [
        sample_dir / "bed_run_north.json",
        sample_dir / "bed_run_south.json",
    ]
    return [path for path in candidates if path.is_file()]


def run_demo_diagnostics() -> dict[str, Any]:
    pipeline = PhosphoRoasterPipeline(db_path=":memory:")
    probe = RoastEquivProbeService()
    try:
        sample_files = _default_sample_paths()
        outcomes: list[dict[str, Any]] = []
        if sample_files:
            for idx, fpath in enumerate(sample_files, 1):
                raw = json.loads(fpath.read_text(encoding="utf-8"))
                outcome = pipeline.submit_batch(
                    idempotency_key=str(raw.get("run_id", f"demo-run-{idx}")),
                    raw_packets=raw["packets"],
                    window_cutoff_ms=int(raw["window_cutoff_ms"]),
                )
                outcomes.append(outcome.to_dict())
        else:
            packets, cutoff = probe.synthesize_stream(12, seed=9802)
            outcome = pipeline.submit_batch(
                idempotency_key="demo-synthetic-01",
                raw_packets=packets,
                window_cutoff_ms=cutoff,
            )
            outcomes.append(outcome.to_dict())

        synth_packets, synth_cutoff = probe.synthesize_stream(18, seed=9802)
        parity = probe.verify_topology_parity(synth_packets, synth_cutoff)
        return {
            "mode": "demo",
            "submitted_runs": outcomes,
            "active_epoch": pipeline.get_active_epoch(),
            "quarantine_events": pipeline.list_quarantine_events(active_only=True),
            "dedup_registry": pipeline.get_dedup_registry_stats(),
            "topology_parity_ok": parity.all_passed,
            "parity_max_metric_drift": parity.max_metric_drift,
            "parity_max_weight_drift": parity.max_weight_drift,
        }
    finally:
        pipeline.close()


def run_benchmark(items: int, batches: int) -> dict[str, Any]:
    probe = RoastEquivProbeService()
    intake = GypsumFeedWindowService()
    total_items = max(12, int(items))
    batch_count = max(1, int(batches))
    chunk_size = max(1, total_items // batch_count)

    packets, cutoff = probe.synthesize_stream(total_items, seed=98020)
    policy = FeedWindowPolicy(window_cutoff_ms=cutoff, lookback_ms=86_400_000)
    chunks = intake.partition_micro_batches(packets, [chunk_size])

    pipeline = PhosphoRoasterPipeline(db_path=":memory:")
    latencies_ms: list[float] = []
    was_tracing = tracemalloc.is_tracing()
    try:
        if not was_tracing:
            tracemalloc.start()
        tracemalloc.reset_peak()
        t_start = time.perf_counter()
        for idx, chunk in enumerate(chunks, 1):
            t0 = time.perf_counter()
            pipeline.submit_batch(
                idempotency_key=f"bench-batch-{idx:05d}",
                raw_packets=chunk,
                window_cutoff_ms=policy.window_cutoff_ms,
                lookback_ms=policy.lookback_ms,
            )
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
        total_sec = max(1e-9, time.perf_counter() - t_start)
        _, peak_bytes = tracemalloc.get_traced_memory()
    finally:
        if not was_tracing and tracemalloc.is_tracing():
            tracemalloc.stop()
        pipeline.close()

    sorted_lat = sorted(latencies_ms)
    p95_idx = min(len(sorted_lat) - 1, int(0.95 * (len(sorted_lat) - 1)))
    p95_ms = sorted_lat[p95_idx] if sorted_lat else 0.0
    throughput = total_items / total_sec

    return {
        "mode": "bench",
        "items": total_items,
        "batches_executed": len(chunks),
        "elapsed_ms": round(total_sec * 1000.0, 3),
        "throughput_items_per_sec": round(throughput, 2),
        "p95_ms": round(p95_ms, 3),
        "peak_memory_kb": round(peak_bytes / 1024.0, 3),
    }


def run_fault_replay_cli(items: int = 24) -> dict[str, Any]:
    probe = RoastEquivProbeService()
    packets, cutoff = probe.synthesize_stream(max(12, int(items)), seed=98021)
    parity = probe.verify_topology_parity(packets, cutoff)
    faults = probe.run_fault_replay()
    memory = probe.run_memory_probe(scales=(40, 120, 360))
    return {
        "mode": "fault-replay",
        "topology_parity": parity.to_dict(),
        "fault_replay": faults.to_dict(),
        "memory_probe": memory.to_dict(),
        "overall_ok": parity.all_passed and faults.all_passed and memory.linear_memory_ok,
    }


def run_dedup_replay_cli(items: int, overlap: int, threads: int, stress_batches: int) -> dict[str, Any]:
    probe = RoastEquivProbeService()
    report = probe.run_dedup_replay(
        items=items, overlap=overlap, threads=threads, stress_batches=stress_batches
    )
    return {
        "mode": "dedup-replay",
        "dedup_replay": report.to_dict(),
        "overall_ok": report.all_passed,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="phospho_roaster",
        description="Fluidized-bed phosphogypsum calcination sulfur conversion alignment CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run sample calcination alignment diagnostics")

    bench_p = sub.add_parser("bench", help="Benchmark micro-batch throughput, p95 latency, and memory")
    bench_p.add_argument("--items", type=int, default=400, help="Total flue gas packets to synthesize")
    bench_p.add_argument("--batches", type=int, default=20, help="Number of micro-batches")

    fault_p = sub.add_parser("fault-replay", help="Verify topology parity and replay concurrency/version faults")
    fault_p.add_argument("--items", type=int, default=24, help="Packets used in topology parity verification")

    dedup_p = sub.add_parser(
        "dedup-replay",
        help="Replay dedup adjudication scenarios (replay/conflict/overlap/stress) and emit audit slips",
    )
    dedup_p.add_argument("--items", type=int, default=48, help="Packets synthesized for alignment scenarios")
    dedup_p.add_argument("--overlap", type=int, default=10, help="Overlapping points between adjacent windows")
    dedup_p.add_argument("--threads", type=int, default=4, help="Concurrent submitter threads")
    dedup_p.add_argument("--stress-batches", type=int, default=10, help="Batches used in the thermal stress probe")

    serve_p = sub.add_parser("serve", help="Start standard-library HTTP API server")
    serve_p.add_argument("--host", default="0.0.0.0", help="Bind host")
    serve_p.add_argument("--port", type=int, default=8080, help="Bind port")
    serve_p.add_argument(
        "--db-path",
        default=os.environ.get("ROASTER_DB_PATH", ":memory:"),
        help="SQLite WAL checkpoint path",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        print(json.dumps(run_demo_diagnostics(), ensure_ascii=False, indent=2, sort_keys=True))
        return 0

    if args.command == "bench":
        print(json.dumps(run_benchmark(args.items, args.batches), ensure_ascii=False, indent=2, sort_keys=True))
        return 0

    if args.command == "fault-replay":
        result = run_fault_replay_cli(items=args.items)
        print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        return 0 if result["overall_ok"] else 1

    if args.command == "dedup-replay":
        result = run_dedup_replay_cli(args.items, args.overlap, args.threads, args.stress_batches)
        print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        return 0 if result["overall_ok"] else 1

    if args.command == "serve":
        pipeline = PhosphoRoasterPipeline(db_path=args.db_path)
        server = create_http_server(args.host, args.port, pipeline)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            pipeline.close()
        return 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
