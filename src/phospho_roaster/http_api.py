"""Standard-library ThreadingHTTPServer API for fluidized-bed calcination alignment."""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
from typing import Any
from urllib.parse import parse_qs, urlparse

from phospho_roaster.pipeline import PhosphoRoasterPipeline
from phospho_roaster.roast_wal_vault import BatchContentConflictError, VaultConflictError

ROUTE_CATALOG: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and active epoch status"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP API routes"},
    {
        "method": "POST",
        "path": "/api/v1/roaster/batches",
        "summary": "Submit fluidized-bed flue gas batch with causal cutoff and exact alignment",
    },
    {
        "method": "GET",
        "path": "/api/v1/roaster/epochs",
        "summary": "Inspect active epoch, historical rule epochs, and active quarantines",
    },
    {
        "method": "POST",
        "path": "/api/v1/roaster/retract",
        "summary": "Retract a late or contaminated bed batch cleanly from active ledgers",
    },
    {
        "method": "POST",
        "path": "/api/v1/roaster/rollback",
        "summary": "Roll back calcination rule epoch and fence downstream accumulators",
    },
    {
        "method": "GET",
        "path": "/api/v1/roaster/dedup/audits",
        "summary": "List persisted cross-batch dedup adjudication audit slips (核查单)",
    },
)


class RoasterApiRouter:
    """Thread-safe JSON router dispatching calcination HTTP API calls to the pipeline."""

    def __init__(self, pipeline: PhosphoRoasterPipeline) -> None:
        self._pipeline = pipeline
        self._lock = threading.Lock()

    def dispatch(
        self,
        method: str,
        raw_path: str,
        payload: dict[str, Any] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        path = urlparse(raw_path).path.rstrip("/") or "/"
        verb = method.upper()

        if verb == "GET" and path == "/healthz":
            with self._lock:
                active = self._pipeline.get_active_epoch()
            return (
                int(HTTPStatus.OK),
                {
                    "status": "ok",
                    "service": "phospho_roaster",
                    "active_epoch_id": active["epoch_id"],
                    "active_revision_token": active["revision_token"],
                },
            )

        if verb == "GET" and path == "/routes":
            return (
                int(HTTPStatus.OK),
                {"service": "phospho_roaster", "routes": list(ROUTE_CATALOG)},
            )

        if verb == "GET" and path == "/api/v1/roaster/epochs":
            with self._lock:
                return (
                    int(HTTPStatus.OK),
                    {
                        "active_epoch": self._pipeline.get_active_epoch(),
                        "epochs": self._pipeline.list_epochs(),
                        "active_quarantine_events": self._pipeline.list_quarantine_events(True),
                    },
                )

        if verb == "GET" and path == "/api/v1/roaster/dedup/audits":
            query = parse_qs(urlparse(raw_path).query)
            try:
                limit = int(query.get("limit", ["50"])[0])
            except (TypeError, ValueError):
                limit = 50
            with self._lock:
                return (
                    int(HTTPStatus.OK),
                    {
                        "service": "phospho_roaster",
                        "registry": self._pipeline.get_dedup_registry_stats(),
                        "audits": self._pipeline.list_dedup_audits(limit=limit),
                    },
                )

        body = payload or {}
        if verb == "POST" and path == "/api/v1/roaster/batches":
            return self._handle_submit_batch(body)

        if verb == "POST" and path == "/api/v1/roaster/retract":
            return self._handle_retract(body)

        if verb == "POST" and path == "/api/v1/roaster/rollback":
            return self._handle_rollback(body)

        return (
            int(HTTPStatus.NOT_FOUND),
            {"error": "route_not_found", "method": verb, "path": path},
        )

    def _handle_submit_batch(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        idempotency_key = str(body.get("idempotency_key", "")).strip()
        packets = body.get("packets")
        if not idempotency_key:
            return int(HTTPStatus.BAD_REQUEST), {"error": "missing_idempotency_key"}
        if not isinstance(packets, list):
            return int(HTTPStatus.BAD_REQUEST), {"error": "packets_must_be_list"}
        if "window_cutoff_ms" not in body:
            return int(HTTPStatus.BAD_REQUEST), {"error": "missing_window_cutoff_ms"}

        try:
            with self._lock:
                outcome = self._pipeline.submit_batch(
                    idempotency_key=idempotency_key,
                    raw_packets=packets,
                    window_cutoff_ms=int(body["window_cutoff_ms"]),
                    lookback_ms=int(body.get("lookback_ms", 3_600_000)),
                    expected_epoch=body.get("expected_epoch"),
                    expected_revision=body.get("expected_revision"),
                    forced_dedup_strategy=body.get("dedup_strategy"),
                )
            return int(HTTPStatus.OK), outcome.to_dict()
        except BatchContentConflictError as exc:
            return int(HTTPStatus.CONFLICT), {"error": "batch_content_conflict", "detail": exc.detail}
        except VaultConflictError as exc:
            return int(HTTPStatus.CONFLICT), {"error": "optimistic_lock_conflict", "detail": str(exc)}
        except (KeyError, TypeError, ValueError) as exc:
            return int(HTTPStatus.BAD_REQUEST), {"error": "invalid_batch_payload", "detail": str(exc)}

    def _handle_retract(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        idempotency_key = str(body.get("idempotency_key", "")).strip()
        if not idempotency_key:
            return int(HTTPStatus.BAD_REQUEST), {"error": "missing_idempotency_key"}
        try:
            with self._lock:
                receipt = self._pipeline.retract_batch(
                    idempotency_key=idempotency_key,
                    expected_epoch=body.get("expected_epoch"),
                    expected_revision=body.get("expected_revision"),
                )
            return int(HTTPStatus.OK), receipt
        except KeyError as exc:
            return int(HTTPStatus.NOT_FOUND), {"error": "batch_not_found", "detail": str(exc)}
        except VaultConflictError as exc:
            return int(HTTPStatus.CONFLICT), {"error": "retract_conflict", "detail": str(exc)}
        except (TypeError, ValueError) as exc:
            return int(HTTPStatus.BAD_REQUEST), {"error": "invalid_retract_payload", "detail": str(exc)}

    def _handle_rollback(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        if "target_epoch_id" not in body:
            return int(HTTPStatus.BAD_REQUEST), {"error": "missing_target_epoch_id"}
        try:
            with self._lock:
                receipt = self._pipeline.rollback_to_epoch(int(body["target_epoch_id"]))
            return int(HTTPStatus.OK), receipt
        except KeyError as exc:
            return int(HTTPStatus.NOT_FOUND), {"error": "epoch_not_found", "detail": str(exc)}
        except (TypeError, ValueError) as exc:
            return int(HTTPStatus.BAD_REQUEST), {"error": "invalid_rollback_payload", "detail": str(exc)}


def create_http_server(
    host: str,
    port: int,
    pipeline: PhosphoRoasterPipeline,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to the supplied pipeline instance."""
    router = RoasterApiRouter(pipeline)

    class RoasterRequestHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            status, data = router.dispatch("GET", self.path, None)
            self._send_json(status, data)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw_bytes = self.rfile.read(length) if length > 0 else b"{}"
            try:
                body = json.loads(raw_bytes.decode("utf-8"))
                if not isinstance(body, dict):
                    raise ValueError("JSON root must be an object")
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
                self._send_json(
                    int(HTTPStatus.BAD_REQUEST),
                    {"error": "malformed_json", "detail": str(exc)},
                )
                return
            status, data = router.dispatch("POST", self.path, body)
            self._send_json(status, data)

        def log_message(self, format: str, *args: object) -> None:
            return

        def _send_json(self, status: int, data: dict[str, Any]) -> None:
            encoded = json.dumps(data, ensure_ascii=False, sort_keys=True).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

    return ThreadingHTTPServer((host, int(port)), RoasterRequestHandler)
