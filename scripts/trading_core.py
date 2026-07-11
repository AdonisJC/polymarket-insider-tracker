#!/usr/bin/env python3
"""Thin entry point; all behavior lives in ``trading_core.cli``."""

from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from trading_core.cli import main


if __name__ == "__main__":
    raise SystemExit(main())
