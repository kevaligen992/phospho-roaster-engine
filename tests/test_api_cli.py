"""Unit tests for pipeline HTTP API router, ephemeral HTTP server, and CLI subcommands."""

from __future__ import annotations

import io
import json
import threading
import unittest
from contextlib import redirect_stdout
from urllib.request import Request, urlopen

from phospho_roaster.cli import main as cli_main
from phospho_roaster.http_api import RoasterApiRouter, create_http_server
from phospho_roaster.pipeline import PhosphoRoasterPipeline


def _sample_http_payload(key: str = "http-batch-01", cutoff: int = 1765280000000) -> dict[str, object]:
    return {
        "idempotency_key": key,
        "window_cutoff_ms": cutoff,
        "packets": [
            {
                "bed_id": "FB-API-01",
                "sensor_slot": "S01",
                "observed_ts_ms": cutoff - 20_000,
                "packet_seq": 1,
                "so2_kpa": 11.4,
                "o2_kpa": 6.1,
                "bed_temp_c": 1085.0,
                "feed_tph": 28.4,
                "dust_mg_nm3": 148.0,
                "conversion_ratio": 0.914,
            },
            {
                "bed_id": "FB-API-02",
                "sensor_slot": "S01",
                "observed_ts_ms": cutoff - 10_000,
                "packet_seq": 2,
                "so2_kpa": 11.7,
                "o2_kpa": 5.9,
                "bed_temp_c": 1091.0,
                "feed_tph": 29.0,
                "dust_mg_nm3": 1220.0,
                "conversion_ratio": 0.725,
            },
            {
                "bed_id": "FB-API-FUT",
                "sensor_slot": "S01",
                "observed_ts_ms": cutoff + 5_000,
                "packet_seq": 3,
                "so2_kpa": 12.2,
                "o2_kpa": 5.8,
                "bed_temp_c": 1100.0,
                "feed_tph": 29.5,
                "dust_mg_nm3": 150.0,
                "conversion_ratio": 0.94,
            },
        ],
    }


class TestApiAndCli(unittest.TestCase):
    def test_router_healthz_and_routes(self) -> None:
        pipeline = PhosphoRoasterPipeline(":memory:")
        try:
            router = RoasterApiRouter(pipeline)
            status_h, body_h = router.dispatch("GET", "/healthz")
            self.assertEqual(status_h, 200)
            self.assertEqual(body_h["status"], "ok")

            status_r, body_r = router.dispatch("GET", "/routes")
            self.assertEqual(status_r, 200)
            paths = {item["path"] for item in body_r["routes"]}
            self.assertIn("/api/v1/roaster/batches", paths)
            self.assertIn("/api/v1/roaster/epochs", paths)
            self.assertIn("/api/v1/roaster/retract", paths)
            self.assertIn("/api/v1/roaster/rollback", paths)
        finally:
            pipeline.close()

    def test_router_batch_retract_and_rollback_lifecycle(self) -> None:
        pipeline = PhosphoRoasterPipeline(":memory:")
        try:
            router = RoasterApiRouter(pipeline)
            status, body = router.dispatch("POST", "/api/v1/roaster/batches", _sample_http_payload("k-1"))
            self.assertEqual(status, 200)
            self.assertEqual(body["quarantined_beds"], ["FB-API-02"])
            self.assertEqual(body["rejected_packet_count"], 1)

            status_ep, body_ep = router.dispatch("GET", "/api/v1/roaster/epochs")
            self.assertEqual(status_ep, 200)
            self.assertEqual(len(body_ep["active_quarantine_events"]), 1)

            status_ret, body_ret = router.dispatch("POST", "/api/v1/roaster/retract", {"idempotency_key": "k-1"})
            self.assertEqual(status_ret, 200)
            self.assertEqual(body_ret["remaining_packet_count"], 0)

            status_rb, body_rb = router.dispatch("POST", "/api/v1/roaster/rollback", {"target_epoch_id": 1})
            self.assertEqual(status_rb, 200)
            self.assertEqual(body_rb["target_epoch_id"], 1)
        finally:
            pipeline.close()

    def test_router_error_codes_for_invalid_and_conflict(self) -> None:
        pipeline = PhosphoRoasterPipeline(":memory:")
        try:
            router = RoasterApiRouter(pipeline)
            bad_status, _ = router.dispatch("POST", "/api/v1/roaster/batches", {"packets": []})
            self.assertEqual(bad_status, 400)

            nf_status, _ = router.dispatch("GET", "/api/v1/unknown")
            self.assertEqual(nf_status, 404)

            conflict_payload = _sample_http_payload("k-conflict")
            conflict_payload["expected_epoch"] = 99
            conflict_status, _ = router.dispatch("POST", "/api/v1/roaster/batches", conflict_payload)
            self.assertEqual(conflict_status, 409)
        finally:
            pipeline.close()

    def test_ephemeral_localhost_http_smoke(self) -> None:
        pipeline = PhosphoRoasterPipeline(":memory:")
        server = create_http_server("127.0.0.1", 0, pipeline)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urlopen(f"http://127.0.0.1:{port}/healthz", timeout=2) as resp:
                self.assertEqual(resp.status, 200)
                health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["service"], "phospho_roaster")

            req = Request(
                f"http://127.0.0.1:{port}/api/v1/roaster/batches",
                data=json.dumps(_sample_http_payload("smoke-01")).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(req, timeout=2) as resp:
                self.assertEqual(resp.status, 200)
                body = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(body["idempotency_key"], "smoke-01")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
            pipeline.close()

    def test_cli_demo_returns_valid_json(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["demo"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["mode"], "demo")
        self.assertTrue(data["topology_parity_ok"])

    def test_cli_bench_returns_metrics(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["bench", "--items", "60", "--batches", "6"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["mode"], "bench")
        self.assertGreater(data["throughput_items_per_sec"], 0.0)
        self.assertGreaterEqual(data["p95_ms"], 0.0)
        self.assertGreater(data["peak_memory_kb"], 0.0)

    def test_cli_fault_replay_passes_overall(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["fault-replay", "--items", "18"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["mode"], "fault-replay")
        self.assertTrue(data["overall_ok"])


if __name__ == "__main__":
    unittest.main()
