#!/usr/bin/env python3
"""Validate metric references in the provisioned aggbalancer dashboard.

The dashboard is the source of truth for which aggbalancer_* series the
observability stack expects. This script extracts every such name from the
dashboard JSON and checks that it is defined in one of the Rust metric
definition files. Histogram-derived series (`_bucket`, `_sum`, `_count`) are
resolved back to their base histogram name, which is what the Rust files
declare.

Only the Python standard library is used.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
DEFAULT_DASHBOARD = SCRIPT_DIR / "grafana" / "dashboards" / "aggbalancer.json"
DEFAULT_SOURCES = (
    REPO_ROOT / "crates" / "metrics" / "src" / "lib.rs",
    REPO_ROOT / "bin" / "aggbalancerd" / "src" / "balancer.rs",
)

METRIC_TOKEN = re.compile(r"(?<![A-Za-z0-9_])aggbalancer_[a-z0-9_]+")
DERIVED_SUFFIXES = ("_bucket", "_sum", "_count")

# The Rust files declare metrics as `Opts::new("name", ...)`,
# `HistogramOpts::new("name", ...)`, or `IntCounter/Gauge/...::new("name", ...)`.
# Parse those definitions instead of every aggbalancer_* token in the file,
# which would also match crate names such as `aggbalancer_metrics`.
OPT_DEFINITION = re.compile(r"\b(?:Opts|HistogramOpts)::new\(\s*\"([^\"]+)\"")
DIRECT_DEFINITION = re.compile(
    r"\b(?:IntCounter|IntGauge|Gauge|IntCounterVec|IntGaugeVec)::new\(\s*\"([^\"]+)\""
)


def iter_strings(value: object):
    """Yield every string nested in a decoded JSON value."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for nested in value.values():
            yield from iter_strings(nested)
    elif isinstance(value, list):
        for nested in value:
            yield from iter_strings(nested)


def resolve_metric(name: str, known: set[str]) -> str | None:
    """Return the declared base metric for name, or None if unknown."""
    if name in known:
        return name
    for suffix in DERIVED_SUFFIXES:
        if name.endswith(suffix):
            base = name[: -len(suffix)]
            if base in known:
                return base
    return None


def metric_tokens(text: str) -> set[str]:
    return set(METRIC_TOKEN.findall(text))


def metric_definitions(text: str) -> set[str]:
    names = set(OPT_DEFINITION.findall(text))
    names |= set(DIRECT_DEFINITION.findall(text))
    return {name for name in names if name.startswith("aggbalancer_")}


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Validate aggbalancer_* metric names referenced by the dashboard."
    )
    parser.add_argument(
        "--dashboard",
        type=Path,
        default=DEFAULT_DASHBOARD,
        help=f"dashboard JSON to check (default: {DEFAULT_DASHBOARD})",
    )
    parser.add_argument(
        "--source",
        type=Path,
        action="append",
        dest="sources",
        help="Rust source file that defines metric names (repeatable)",
    )
    args = parser.parse_args()

    sources = tuple(args.sources) if args.sources else DEFAULT_SOURCES

    print(f"dashboard: {args.dashboard}")
    print("sources:")
    known: set[str] = set()
    for source in sources:
        if not source.is_file():
            print(f"FAIL: source file not found: {source}", file=sys.stderr)
            return 1
        names = metric_definitions(source.read_text(encoding="utf-8"))
        known |= names
        print(f"  {source}: {len(names)} aggbalancer_* metric definitions")

    try:
        raw = args.dashboard.read_text(encoding="utf-8")
        dashboard = json.loads(raw)
    except FileNotFoundError:
        print(f"FAIL: dashboard not found: {args.dashboard}", file=sys.stderr)
        return 1
    except json.JSONDecodeError as error:
        print(
            f"FAIL: malformed JSON in {args.dashboard}: "
            f"{error.msg} (line {error.lineno}, column {error.colno})",
            file=sys.stderr,
        )
        return 2
    except OSError as error:
        print(f"FAIL: cannot read {args.dashboard}: {error}", file=sys.stderr)
        return 1

    if not isinstance(dashboard, dict):
        print("FAIL: dashboard JSON must be an object", file=sys.stderr)
        return 2

    referenced: set[str] = set()
    for text in iter_strings(dashboard):
        referenced |= metric_tokens(text)

    if not referenced:
        print("FAIL: dashboard references no aggbalancer_* metrics", file=sys.stderr)
        return 1

    resolved: dict[str, str] = {}
    missing: list[str] = []
    for name in sorted(referenced):
        base = resolve_metric(name, known)
        if base is None:
            missing.append(name)
        else:
            resolved[name] = base

    print(f"referenced aggbalancer_* series: {len(referenced)}")
    for name in sorted(resolved):
        base = resolved[name]
        if name == base:
            print(f"  ok      {name}")
        else:
            print(f"  derived {name} -> {base}")

    if missing:
        print(
            f"FAIL: {len(missing)} metric name(s) not found in the Rust sources:",
            file=sys.stderr,
        )
        for name in missing:
            print(f"  {name}", file=sys.stderr)
        return 1

    base_names = sorted(set(resolved.values()))
    print(
        f"OK: {len(referenced)} referenced series resolve to "
        f"{len(base_names)} declared metric name(s)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
