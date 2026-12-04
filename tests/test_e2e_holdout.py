"""End-to-end tests covering CLI workflows, pure API handler, and live ThreadingHTTPServer."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.request
from pathlib import Path

from mutex_holdout_guard.api import create_http_server, handle_holdout_api
from mutex_holdout_guard.cli import run_degraded_workflow, run_demo_workflow


class TestEndToEndHoldoutGuard(unittest.TestCase):
    """Exercise full CLI and HTTP API flows across all seven modules."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="e2e_holdout_")
        self.db_path = Path(self._tmp.name) / "e2e.sqlite3"
        self.config_path = Path(__file__).resolve().parents[1] / "configs" / "mutex_domains.json"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_cli_demo_workflow_completes_allocation_breach_reclaim_and_audit(self) -> None:
        """CLI demo workflow runs end-to-end and passes conservation and ledger verification."""
        out = run_demo_workflow(db_path=self.db_path, config_path=self.config_path)
        self.assertEqual(out["mode"], "demo")
        self.assertEqual(out["journal_mode"], "wal")
        self.assertTrue(out["conflict_scan"]["is_mutually_exclusive"])
        self.assertTrue(out["holdout_isolation"]["isolated"])
        self.assertTrue(out["reclaim_execution"]["evaluation"]["should_trip"])
        self.assertGreater(out["reclaim_execution"]["reclaimed_buckets"], 0)
        self.assertTrue(out["audit_report"]["overall_passed"])

    def test_cli_degraded_workflow_exercises_all_edge_traps(self) -> None:
        """CLI degraded workflow validates conflict rejection, stale lock, leakage, Welford, and zero arm."""
        out = run_degraded_workflow(db_path=self.db_path, config_path=self.config_path)
        self.assertEqual(out["mode"], "degraded")
        self.assertGreaterEqual(out["conflict_arbitration"]["rejected_count"], 2)
        self.assertTrue(out["optimistic_lock"]["stale_write_rejected"])
        self.assertFalse(out["config_hash_cache"]["hit_after_config_change"])
        self.assertTrue(out["temporal_leakage_audit"]["leakage_detected"])
        self.assertEqual(out["temporal_leakage_audit"]["dropped_future_count"], 2)
        self.assertGreater(out["welford_huge_offset"]["variance"], 2.0)
        self.assertEqual(out["empty_arm_comparison"]["status"], "insufficient_data")

    def test_api_allocate_evaluate_auto_reclaim_and_audit_flow(self) -> None:
        """Pure API handler chains /api/slots/allocate -> /api/guardrail/evaluate -> /api/audit."""
        st_health, health = handle_holdout_api("GET", "/healthz", db_path=self.db_path, config_path=self.config_path)
        self.assertEqual(st_health, 200)
        self.assertEqual(health["status"], "ok")

        st_alloc, alloc = handle_holdout_api(
            "POST",
            "/api/slots/allocate",
            {
                "domain_id": "home_feed_ranker",
                "expected_version": 0,
                "slot_requests": [
                    {"experiment_id": "exp_alpha", "owner": "rec", "weight": 0.4, "priority": 90},
                    {"experiment_id": "exp_beta", "owner": "rec", "weight": 0.6, "priority": 80},
                ],
            },
            db_path=self.db_path,
            config_path=self.config_path,
        )
        self.assertEqual(st_alloc, 200)
        self.assertEqual(alloc["commit"]["new_version"], 1)

        # Stale expected_version returns HTTP 409
        st_stale, stale_body = handle_holdout_api(
            "POST",
            "/api/slots/allocate",
            {
                "domain_id": "home_feed_ranker",
                "expected_version": 0,
                "slot_requests": [{"experiment_id": "exp_gamma", "owner": "rec", "weight": 1.0}],
            },
            db_path=self.db_path,
            config_path=self.config_path,
        )
        self.assertEqual(st_stale, 409)
        self.assertEqual(stale_body["error_code"], "STALE_SNAPSHOT_VERSION")

        st_eval, eval_res = handle_holdout_api(
            "POST",
            "/api/guardrail/evaluate",
            {
                "domain_id": "home_feed_ranker",
                "experiment_id": "exp_beta",
                "metric_name": "gmv_per_impression",
                "auto_reclaim": True,
                "window_index": 2,
                "total_windows": 4,
                "previous_breach_streak": 1,
                "control": {"values": [10.0 + (i % 3) * 0.1 for i in range(30)], "conversions": 20, "exposures": 30},
                "treatment": {"values": [8.4 + (i % 3) * 0.1 for i in range(30)], "conversions": 10, "exposures": 30},
            },
            db_path=self.db_path,
            config_path=self.config_path,
        )
        self.assertEqual(st_eval, 200)
        self.assertEqual(eval_res["reclaim_execution"]["new_snapshot_version"], 2)

        st_audit, audit = handle_holdout_api(
            "GET", "/api/audit?domain_id=home_feed_ranker", db_path=self.db_path, config_path=self.config_path
        )
        self.assertEqual(st_audit, 200)
        self.assertTrue(audit["overall_passed"])
        self.assertEqual(audit["latest_version"], 2)

    def test_api_explicit_reclaim_endpoint_frees_slot(self) -> None:
        """POST /api/slots/reclaim frees a named experiment and preserves 10,000-bucket conservation."""
        handle_holdout_api(
            "POST",
            "/api/slots/allocate",
            {
                "domain_id": "search_relevance_core",
                "slot_requests": [
                    {"experiment_id": "exp_s1", "owner": "search", "weight": 0.5, "priority": 90},
                    {"experiment_id": "exp_s2", "owner": "search", "weight": 0.5, "priority": 80},
                ],
            },
            db_path=self.db_path,
            config_path=self.config_path,
        )
        st_rec, rec = handle_holdout_api(
            "POST",
            "/api/slots/reclaim",
            {"domain_id": "search_relevance_core", "experiment_id": "exp_s2", "metric_name": "zero_result_rate"},
            db_path=self.db_path,
            config_path=self.config_path,
        )
        self.assertEqual(st_rec, 200)
        self.assertEqual(rec["reclaimed_buckets"], 4800)
        self.assertTrue(rec["holdout_untouched"])

    def test_live_threading_http_server_healthz_and_routes(self) -> None:
        """Live stdlib ThreadingHTTPServer responds on ephemeral port for /healthz and /routes."""
        server = create_http_server("127.0.0.1", 0, db_path=self.db_path, config_path=self.config_path)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                body = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(body["status"], "ok")
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/routes", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                routes_body = json.loads(resp.read().decode("utf-8"))
                paths = {r["path"] for r in routes_body["routes"]}
                self.assertIn("/api/slots/allocate", paths)
                self.assertIn("/api/audit", paths)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
