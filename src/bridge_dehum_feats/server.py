from __future__ import annotations

import argparse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import sys
from typing import Any
from urllib.parse import urlparse

from .bridge_contract_vault.contracts import ContractNotFoundError, OptimisticLockConflictError
from .bridge_wal_db import WalStorageReadOnlyError
from .cable_recovery_guard.contracts import RecoveryGuardError
from .cable_stream_guard.contracts import TelemetryTimestampError
from .dewpoint_schema_bridge.contracts import SchemaBridgeError, SchemaDagCycleError
from .feature_router import BridgeFeatureRouter

API_ROUTES: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "Service health, storage mode, and active config_hash"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP API routes"},
    {"method": "GET", "path": "/api/bridge/contracts", "summary": "List bridge dehumidification contracts"},
    {"method": "POST", "path": "/api/bridge/contracts/upgrade", "summary": "Upgrade contract with optimistic lock"},
    {"method": "POST", "path": "/api/bridge/contracts/rollback", "summary": "Rollback contract to historical version"},
    {"method": "POST", "path": "/api/bridge/features/assemble", "summary": "Assemble guarded, bridged, fallback-muxed feature frames"},
    {"method": "GET", "path": "/api/bridge/audit", "summary": "Inspect SHA-256 hash-chain audit entries and integrity"},
    {"method": "POST", "path": "/api/bridge/drift", "summary": "Evaluate PSI/KS drift and outage fallback coverage"},
    {"method": "POST", "path": "/api/bridge/recovery/report", "summary": "Run power-cycle recovery consistency check and return verifiable monitoring feature sheet"},
]


class BridgeHttpApplication:
    """Testable HTTP request dispatcher wrapping BridgeFeatureRouter."""

    def __init__(self, router: BridgeFeatureRouter) -> None:
        self.router = router

    def dispatch(self, method: str, raw_path: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
        path = urlparse(raw_path).path
        payload = body or {}

        if method == "GET" and path == "/healthz":
            return HTTPStatus.OK.value, self.router.health_status()

        if method == "GET" and path == "/routes":
            return HTTPStatus.OK.value, {"routes": API_ROUTES}

        if method == "GET" and path == "/api/bridge/contracts":
            contracts = [c.to_dict() for c in self.router.contract_vault.list_contracts()]
            active = self.router.contract_vault.get_active_contract()
            return HTTPStatus.OK.value, {
                "storage_mode": self.router.db.storage_mode,
                "active_contract_id": active.contract_id,
                "active_config_hash": active.config_hash,
                "contracts": contracts,
            }

        if method == "GET" and path == "/api/bridge/audit":
            verification = self.router.audit_ledger.verify_chain()
            entries = [e.to_dict() for e in self.router.audit_ledger.recent_entries(limit=100)]
            return HTTPStatus.OK.value, {
                "cache_state": self.router.audit_ledger.cache_state().to_dict(),
                "verification": verification.to_dict(),
                "entries": entries,
            }

        if method == "POST" and path == "/api/bridge/contracts/upgrade":
            try:
                receipt = self.router.contract_vault.upgrade_contract(
                    contract_id=str(payload["contract_id"]),
                    expected_version=int(payload["expected_version"]),
                    spec_updates=payload.get("spec_updates"),
                    schema_version=payload.get("schema_version"),
                    activate=bool(payload.get("activate", True)),
                    reason=str(payload.get("reason", "http_upgrade")),
                )
                return HTTPStatus.OK.value, receipt.to_dict()
            except KeyError as exc:
                return HTTPStatus.BAD_REQUEST.value, {"error": "MissingField", "message": str(exc)}
            except ContractNotFoundError as exc:
                return HTTPStatus.NOT_FOUND.value, {"error": "ContractNotFound", "message": str(exc)}
            except OptimisticLockConflictError as exc:
                return HTTPStatus.CONFLICT.value, {"error": "OptimisticLockConflict", "message": str(exc)}
            except WalStorageReadOnlyError as exc:
                return HTTPStatus.SERVICE_UNAVAILABLE.value, {"error": "ReadOnlyFallback", "message": str(exc)}

        if method == "POST" and path == "/api/bridge/contracts/rollback":
            try:
                receipt = self.router.contract_vault.rollback_contract(
                    contract_id=str(payload["contract_id"]),
                    target_version=int(payload["target_version"]),
                    expected_version=int(payload["expected_version"]),
                    reason=str(payload.get("reason", "http_rollback")),
                )
                return HTTPStatus.OK.value, receipt.to_dict()
            except KeyError as exc:
                return HTTPStatus.BAD_REQUEST.value, {"error": "MissingField", "message": str(exc)}
            except ContractNotFoundError as exc:
                return HTTPStatus.NOT_FOUND.value, {"error": "ContractNotFound", "message": str(exc)}
            except OptimisticLockConflictError as exc:
                return HTTPStatus.CONFLICT.value, {"error": "OptimisticLockConflict", "message": str(exc)}
            except WalStorageReadOnlyError as exc:
                return HTTPStatus.SERVICE_UNAVAILABLE.value, {"error": "ReadOnlyFallback", "message": str(exc)}

        if method == "POST" and path == "/api/bridge/features/assemble":
            try:
                frames = payload.get("frames", [])
                cutoff = str(payload.get("decision_cutoff_utc", "2026-07-18T12:00:00Z"))
                season = str(payload.get("season_bucket", "SUMMER_PLUM"))
                result = self.router.assemble_frames(
                    frames=frames,
                    decision_cutoff_utc=cutoff,
                    season_bucket=season,
                )
                return HTTPStatus.OK.value, result
            except (TelemetryTimestampError, SchemaBridgeError, SchemaDagCycleError, ValueError) as exc:
                return HTTPStatus.BAD_REQUEST.value, {"error": type(exc).__name__, "message": str(exc)}

        if method == "POST" and path == "/api/bridge/drift":
            try:
                base_payload = payload.get("baseline", {"frames": []})
                live_payload = payload.get("live", {"frames": []})
                result = self.router.evaluate_drift_from_payloads(base_payload, live_payload)
                return HTTPStatus.OK.value, result
            except (TelemetryTimestampError, SchemaBridgeError, ValueError) as exc:
                return HTTPStatus.BAD_REQUEST.value, {"error": type(exc).__name__, "message": str(exc)}

        if method == "POST" and path == "/api/bridge/recovery/report":
            try:
                frames = payload.get("frames", [])
                checkpoint_index = payload.get("checkpoint_index")
                season = str(payload.get("season_bucket", "SUMMER_PLUM"))
                result = self.router.run_recovery_check(
                    frames=frames,
                    checkpoint_index=int(checkpoint_index) if checkpoint_index is not None else None,
                    season_bucket=season,
                )
                return HTTPStatus.OK.value, result
            except (RecoveryGuardError, TelemetryTimestampError, ValueError, KeyError) as exc:
                return HTTPStatus.BAD_REQUEST.value, {"error": type(exc).__name__, "message": str(exc)}

        return HTTPStatus.NOT_FOUND.value, {"error": "NotFound", "message": f"No route for {method} {path}"}


def create_server(host: str, port: int, router: BridgeFeatureRouter | None = None) -> ThreadingHTTPServer:
    app = BridgeHttpApplication(router or BridgeFeatureRouter())

    class _Handler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, body: dict[str, Any]) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            status_code, body = app.dispatch("GET", self.path)
            self._send_json(status_code, body)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or "0")
            raw_bytes = self.rfile.read(length) if length > 0 else b"{}"
            try:
                parsed = json.loads(raw_bytes.decode("utf-8"))
                if not isinstance(parsed, dict):
                    self._send_json(HTTPStatus.BAD_REQUEST.value, {"error": "InvalidJsonBody"})
                    return
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST.value, {"error": "InvalidJson", "message": str(exc)})
                return
            status_code, body = app.dispatch("POST", self.path, parsed)
            self._send_json(status_code, body)

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = ThreadingHTTPServer((host, port), _Handler)
    return server


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Bridge dehumidification feature HTTP server")
    parser.add_argument("--host", default=os.environ.get("BRIDGE_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("BRIDGE_PORT", "21717")))
    parser.add_argument("--db-path", default=None)
    args = parser.parse_args(argv)

    router = BridgeFeatureRouter(db_path=args.db_path) if args.db_path else BridgeFeatureRouter()
    srv = create_server(args.host, args.port, router=router)
    print(f"bridge_dehum_feats listening on http://{args.host}:{args.port}", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
