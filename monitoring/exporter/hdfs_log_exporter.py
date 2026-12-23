#!/usr/bin/env python3
"""Prometheus exporter for mtlrtox-tech/cmp03 HDFS_2k.log (zero dependencies).

Parses standard Hadoop/Loghub HDFS log lines and exposes Prometheus text
exposition metrics at /metrics, plus a liveness check at /health.
"""

from __future__ import annotations

import os
import re
import threading
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Dict, Set, Tuple

LOG_LINE_RE = re.compile(
    r"^(?P<date>\d{6})\s+(?P<time>\d{6})\s+(?P<pid>\d+)\s+"
    r"(?P<level>INFO|WARN|ERROR|FATAL|DEBUG)\s+"
    r"(?P<component>[^:]+):\s+(?P<message>.*)$"
)

DATAXCEIVER_EXC_RE = re.compile(
    r"Got exception while serving (?P<block>blk_-?\d+) to /(?P<ip>[0-9.]+):(?P<tail>.*)"
)

BLOCK_RE = re.compile(r"(blk_-?\d+)")


def esc_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def classify_block_event(component: str, message: str) -> str | None:
    msg_lower = message.lower()
    if "receiving block" in msg_lower:
        return "receiving"
    if "received block" in msg_lower:
        return "received"
    if "terminating" in msg_lower and "packetresponder" in component.lower():
        return "packet_responder_terminating"
    if "addstoredblock" in msg_lower:
        return "add_stored_block"
    if "delete" in msg_lower and "block" in msg_lower:
        return "delete"
    if "verification succeeded" in msg_lower:
        return "verification_succeeded"
    if "verification failed" in msg_lower or "corrupt" in msg_lower:
        return "verification_failed"
    return None


def parse_hdfs_log(log_path: Path) -> Dict[str, object]:
    lines_by_level_comp: Counter[Tuple[str, str]] = Counter()
    dx_exceptions: Counter[Tuple[str, str]] = Counter()
    block_events: Counter[str] = Counter()
    unique_blocks: Set[str] = set()
    fatal_events = 0
    parse_errors = 0
    total_lines = 0

    if not log_path.exists():
        return {
            "exists": False,
            "file_size_bytes": 0,
            "total_lines": 0,
            "lines_by_level_comp": lines_by_level_comp,
            "dx_exceptions": dx_exceptions,
            "block_events": block_events,
            "unique_blocks": 0,
            "fatal_events": 0,
            "parse_errors": 0,
            "parsed_at": time.time(),
        }

    file_size = log_path.stat().st_size
    with log_path.open("r", encoding="utf-8", errors="replace") as fh:
        for raw_line in fh:
            line = raw_line.strip()
            if not line:
                continue
            total_lines += 1
            match = LOG_LINE_RE.match(line)
            if not match:
                parse_errors += 1
                continue

            level = match.group("level")
            component = match.group("component").strip()
            message = match.group("message").strip()
            lines_by_level_comp[(level, component)] += 1

            if level == "FATAL":
                fatal_events += 1

            for blk in BLOCK_RE.findall(message):
                unique_blocks.add(blk)

            if "DataXceiver" in component and "Got exception while serving" in message:
                dx_match = DATAXCEIVER_EXC_RE.search(message)
                if dx_match:
                    tail = dx_match.group("tail").strip()
                    if tail == "":
                        dx_exceptions[("true", "truncated_no_stacktrace")] += 1
                    else:
                        exc_type = tail.split(":")[0].strip() or "unknown"
                        dx_exceptions[("false", exc_type[:48])] += 1
                else:
                    dx_exceptions[("true", "unparsed_exception")] += 1

            ev = classify_block_event(component, message)
            if ev:
                block_events[ev] += 1

    return {
        "exists": True,
        "file_size_bytes": file_size,
        "total_lines": total_lines,
        "lines_by_level_comp": lines_by_level_comp,
        "dx_exceptions": dx_exceptions,
        "block_events": block_events,
        "unique_blocks": len(unique_blocks),
        "fatal_events": fatal_events,
        "parse_errors": parse_errors,
        "parsed_at": time.time(),
    }


def render_prometheus_metrics(stats: Dict[str, object], log_path: str) -> str:
    out = [
        "# HELP hdfs_log_file_present Whether HDFS_2k.log exists (1=yes, 0=no).",
        "# TYPE hdfs_log_file_present gauge",
        f'hdfs_log_file_present{{path="{esc_label(log_path)}",repo="mtlrtox-tech/cmp03"}} {1 if stats["exists"] else 0}',
        "# HELP hdfs_log_file_size_bytes Size of HDFS_2k.log in bytes.",
        "# TYPE hdfs_log_file_size_bytes gauge",
        f'hdfs_log_file_size_bytes{{path="{esc_label(log_path)}",repo="mtlrtox-tech/cmp03"}} {stats["file_size_bytes"]}',
        "# HELP hdfs_log_last_parse_timestamp_seconds Unix timestamp of last successful parse.",
        "# TYPE hdfs_log_last_parse_timestamp_seconds gauge",
        f'hdfs_log_last_parse_timestamp_seconds {stats["parsed_at"]:.3f}',
        "# HELP hdfs_log_lines_total Parsed log lines grouped by level and component.",
        "# TYPE hdfs_log_lines_total counter",
    ]
    for (level, comp), count in sorted(stats["lines_by_level_comp"].items()):
        out.append(
            f'hdfs_log_lines_total{{level="{esc_label(level)}",component="{esc_label(comp)}"}} {count}'
        )

    out.extend([
        "# HELP hdfs_dataxceiver_exceptions_total DataXceiver exception lines grouped by truncation flag.",
        "# TYPE hdfs_dataxceiver_exceptions_total counter",
    ])
    if stats["dx_exceptions"]:
        for (truncated, exc_type), count in sorted(stats["dx_exceptions"].items()):
            out.append(
                f'hdfs_dataxceiver_exceptions_total{{truncated="{truncated}",exception_type="{esc_label(exc_type)}"}} {count}'
            )
    else:
        out.append('hdfs_dataxceiver_exceptions_total{truncated="true",exception_type="truncated_no_stacktrace"} 0')

    out.extend([
        "# HELP hdfs_block_events_total Block lifecycle events extracted from HDFS_2k.log.",
        "# TYPE hdfs_block_events_total counter",
    ])
    for ev, count in sorted(stats["block_events"].items()):
        out.append(f'hdfs_block_events_total{{event_type="{esc_label(ev)}"}} {count}')

    out.extend([
        "# HELP hdfs_log_unique_blocks_observed Count of unique blk_* IDs observed in HDFS_2k.log.",
        "# TYPE hdfs_log_unique_blocks_observed gauge",
        f'hdfs_log_unique_blocks_observed {stats["unique_blocks"]}',
        "# HELP hdfs_fatal_events_total Total FATAL log lines observed.",
        "# TYPE hdfs_fatal_events_total counter",
        f'hdfs_fatal_events_total {stats["fatal_events"]}',
        "# HELP hdfs_log_parse_errors_total Total non-empty lines failing regex parsing.",
        "# TYPE hdfs_log_parse_errors_total counter",
        f'hdfs_log_parse_errors_total {stats["parse_errors"]}',
    ])
    return "\n".join(out) + "\n"


class MetricsState:
    def __init__(self, log_path: Path) -> None:
        self.log_path = log_path
        self.lock = threading.Lock()
        self.payload = render_prometheus_metrics(parse_hdfs_log(log_path), str(log_path))

    def refresh(self) -> None:
        stats = parse_hdfs_log(self.log_path)
        rendered = render_prometheus_metrics(stats, str(self.log_path))
        with self.lock:
            self.payload = rendered

    def get(self) -> str:
        with self.lock:
            return self.payload


def make_handler(state: MetricsState):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/health":
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.end_headers()
                self.wfile.write(b"ok\n")
                return
            if self.path.startswith("/metrics"):
                body = state.get().encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(404)
            self.end_headers()

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    return Handler


def main() -> None:
    log_path = Path(os.environ.get("HDFS_LOG_PATH", "/data/HDFS_2k.log"))
    port = int(os.environ.get("EXPORTER_PORT", "9108"))
    interval = max(5, int(os.environ.get("SCRAPE_INTERVAL_SECONDS", "15")))
    watch_mode = os.environ.get("WATCH_MODE", "true").lower() == "true"

    state = MetricsState(log_path)

    def refresher() -> None:
        while True:
            time.sleep(interval)
            state.refresh()

    if watch_mode:
        t = threading.Thread(target=refresher, daemon=True)
        t.start()

    server = HTTPServer(("0.0.0.0", port), make_handler(state))
    print(f"cmp03 hdfs-log-exporter listening on :{port}, reading {log_path}")
    server.serve_forever()


if __name__ == "__main__":
    main()
