from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

_E2E_ROOT = Path(__file__).resolve().parent
if str(_E2E_ROOT) not in sys.path:
    sys.path.insert(0, str(_E2E_ROOT))

from adapters.live_adapter import LivePlatformAdapter
from config import E2EConfig

VALID_TIERS = {"1", "2", "3", "4"}


class JsonSummaryPlugin:
    """In-process pytest plugin capturing per-test outcomes and durations."""

    def __init__(self, mode: str, tier: str) -> None:
        self.mode = mode
        self.tier = tier
        self._start = time.perf_counter()
        self.records: list[dict[str, Any]] = []

    def _infer_tier(self, item: pytest.Item) -> str:
        for t in ("tier1", "tier2", "tier3", "tier4"):
            if t in item.keywords:
                return t
        return "unknown"

    def pytest_runtest_logreport(self, report: pytest.Report) -> None:
        if report.when == "call" or (report.when == "setup" and report.outcome in ("skipped", "failed")):
            self.records.append(
                {
                    "nodeid": report.nodeid,
                    "tier": getattr(report, "e2e_tier", "unknown"),
                    "outcome": report.outcome,
                    "duration_ms": round(float(report.duration) * 1000.0, 3),
                }
            )

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_makereport(self, item: pytest.Item, call: pytest.CallInfo[Any]):
        del call
        outcome = yield
        rep = outcome.get_result()
        rep.e2e_tier = self._infer_tier(item)

    def build_report(self) -> dict[str, Any]:
        duration_ms = round((time.perf_counter() - self._start) * 1000.0, 3)
        passed = sum(1 for r in self.records if r["outcome"] == "passed")
        failed = sum(1 for r in self.records if r["outcome"] == "failed")
        skipped = sum(1 for r in self.records if r["outcome"] == "skipped")
        return {
            "mode": self.mode,
            "tier": self.tier,
            "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "duration_ms": duration_ms,
            "summary": {
                "total": len(self.records),
                "passed": passed,
                "failed": failed,
                "skipped": skipped,
            },
            "tests": self.records,
        }


def parse_tiers(raw_tier: str) -> str | None:
    cleaned = raw_tier.strip().lower()
    if cleaned == "all":
        return None
    parts = [p.strip() for p in cleaned.split(",") if p.strip()]
    if not parts or any(p not in VALID_TIERS for p in parts):
        raise ValueError(
            f"Invalid --tier={raw_tier!r}; expected 'all' or comma-separated subset of 1,2,3,4"
        )
    markers = [f"tier{p}" for p in dict.fromkeys(parts)]
    return " or ".join(markers)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Unified Phase 8 E2E Test Runner (pure synchronous Python)"
    )
    parser.add_argument(
        "--mode",
        choices=("mock", "live"),
        default=None,
        help="Execution mode (default: E2E_MODE env var or 'mock')",
    )
    parser.add_argument(
        "--tier",
        default="all",
        help="Tier filter: 1, 2, 3, 4, comma-separated (e.g. 1,2), or all (default: all)",
    )
    parser.add_argument(
        "--json-report",
        default=None,
        metavar="PATH",
        help="Optional path to write structured JSON test summary report",
    )
    parser.add_argument(
        "--fail-fast",
        action="store_true",
        help="Stop on first test failure (-x)",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Verbose pytest output",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else 2
        return 0 if code == 0 else 2

    try:
        cfg = E2EConfig.from_env(mode_override=args.mode)
        marker_expr = parse_tiers(args.tier)
    except ValueError as exc:
        print(f"[run_e2e] Configuration error: {exc}", file=sys.stderr)
        return 2

    os.environ["E2E_MODE"] = cfg.mode

    if cfg.mode == "live":
        live = LivePlatformAdapter(cfg)
        try:
            ok, errors = live.preflight_check()
        finally:
            live.close()
        if not ok:
            print("[run_e2e] Live mode preflight check failed:", file=sys.stderr)
            for err in errors:
                print(f"  - {err}", file=sys.stderr)
            return 2

    pytest_args: list[str] = [
        str(_E2E_ROOT),
        "-c",
        str(_E2E_ROOT / "pytest.ini"),
        "-p",
        "no:asyncio",
    ]
    if marker_expr:
        pytest_args.extend(["-m", marker_expr])
    if args.fail_fast:
        pytest_args.append("-x")
    if args.verbose:
        pytest_args.append("-v")
    else:
        pytest_args.append("-q")

    plugin = JsonSummaryPlugin(mode=cfg.mode, tier=args.tier)
    exit_code = int(pytest.main(pytest_args, plugins=[plugin]))

    if args.json_report:
        report_path = Path(args.json_report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(
            json.dumps(plugin.build_report(), indent=2), encoding="utf-8"
        )

    if exit_code == 0:
        return 0
    if exit_code in (2, 3, 4):
        return 2
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
