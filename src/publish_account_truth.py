#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import sys
import time

from dashboard_server import DashboardDataLoader


def main() -> int:
    parser = argparse.ArgumentParser(description="Publish the read-only SchemeG account truth contract.")
    parser.add_argument(
        "--project-root",
        default=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    )
    args = parser.parse_args()
    last_result = {}
    for attempt in range(1, 4):
        payload = DashboardDataLoader(os.path.abspath(args.project_root)).load_live_positions_payload(
            publish_account_truth=True
        )
        output = payload.get("account_truth_output") or {}
        summary = (payload.get("account_truth_plane") or {}).get("snapshot") or {}
        last_result = {
            "attempt": attempt,
            "published": bool(output.get("published")),
            "fresh": bool(output.get("fresh")),
            "generated_at": output.get("generated_at"),
            "equity_usdc": summary.get("total_equity_usdc"),
            "open_position_count": summary.get("open_position_count"),
            "current_attention_count": summary.get("current_attention_count"),
        }
        if last_result["published"] and last_result["fresh"]:
            print(json.dumps(last_result, ensure_ascii=False, sort_keys=True))
            return 0
        if attempt < 3:
            time.sleep(5)
            continue
        if output.get("fresh"):
            last_result["using_existing_fresh_snapshot"] = True
            print(json.dumps(last_result, ensure_ascii=False, sort_keys=True))
            return 0
    print(json.dumps(last_result, ensure_ascii=False, sort_keys=True))
    return 1


if __name__ == "__main__":
    sys.exit(main())
