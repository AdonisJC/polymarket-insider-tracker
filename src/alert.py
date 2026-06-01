"""Alert and notification system for the smart-money pipeline.

Sends notifications to configured webhooks (Telegram / Discord / generic)
when critical events occur:
- API failures persisting beyond threshold
- Candidate pool shrinkage
- Health check failures
- Pipeline errors

Designed to be lightweight: no external dependencies beyond requests.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, List, Optional


@dataclass
class AlertEvent:
    level: str  # critical, warning, info
    category: str  # api_failure, candidate_shrink, health_check, pipeline_error
    message: str
    details: Dict = field(default_factory=dict)
    timestamp: Optional[str] = None

    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = datetime.now(timezone.utc).isoformat()


class AlertManager:
    """Manages alert dedup, cooldown, and dispatch."""

    COOLDOWN_MINUTES = {
        "critical": 15,
        "warning": 60,
        "info": 240,
    }

    def __init__(self, data_dir: str = "data"):
        self.webhook_url = os.getenv("ALERT_WEBHOOK_URL", "").strip()
        self.data_dir = data_dir
        self.cooldowns: Dict[str, float] = {}
        self.alert_log: List[Dict] = []
        self.max_log = 200
        self._cooldowns_path = os.path.join(data_dir, "alert-cooldowns.json")
        self._load_cooldowns()

    def _load_cooldowns(self):
        try:
            if os.path.exists(self._cooldowns_path):
                with open(self._cooldowns_path, "r", encoding="utf-8") as f:
                    self.cooldowns = json.load(f)
        except (json.JSONDecodeError, OSError):
            self.cooldowns = {}

    def _save_cooldowns(self):
        try:
            os.makedirs(os.path.dirname(self._cooldowns_path), exist_ok=True)
            with open(self._cooldowns_path, "w", encoding="utf-8") as f:
                json.dump(self.cooldowns, f, indent=2)
        except OSError:
            pass

    def _should_skip(self, key: str, level: str) -> bool:
        now = time.time()
        cooldown_minutes = self.COOLDOWN_MINUTES.get(level, 60)
        last_sent = self.cooldowns.get(key, 0)
        if now - last_sent < cooldown_minutes * 60:
            return True
        return False

    def _record_sent(self, key: str):
        self.cooldowns[key] = time.time()
        self._save_cooldowns()

    def alert(self, event: AlertEvent) -> bool:
        """Send an alert if cooldown allows. Returns True if sent."""
        key = f"{event.level}:{event.category}"
        if self._should_skip(key, event.level):
            return False

        self._record_sent(key)

        payload = {
            "level": event.level,
            "category": event.category,
            "message": event.message,
            "timestamp": event.timestamp,
            "details": event.details,
        }
        self.alert_log.append(payload)
        self.alert_log = self.alert_log[-self.max_log:]

        if not self.webhook_url:
            # Fallback: print to stdout (captured by run logs)
            print(f"[ALERT] [{event.level.upper()}] {event.category}: {event.message}")
            return True

        try:
            requests.post(
                self.webhook_url,
                json=payload,
                headers={"Content-Type": "application/json"},
                timeout=10,
            )
            return True
        except Exception as exc:
            print(f"[ALERT] Failed to send webhook: {exc}")
            return False

    def alert_api_failure(self, api_name: str, error: str, consecutive_count: int = 1):
        level = "critical" if consecutive_count >= 3 else "warning"
        self.alert(AlertEvent(
            level=level,
            category="api_failure",
            message=f"{api_name} failed {consecutive_count} time(s): {error[:200]}",
            details={"api": api_name, "error": error[:200], "consecutive": consecutive_count},
        ))

    def alert_candidate_shrink(self, count: int, expected: int = 50):
        level = "critical" if count < 10 else "warning"
        self.alert(AlertEvent(
            level=level,
            category="candidate_shrink",
            message=f"Candidate pool shrunk to {count} (expected >= {expected})",
            details={"count": count, "expected": expected},
        ))

    def alert_health_check(self, failures: List[str]):
        self.alert(AlertEvent(
            level="warning",
            category="health_check",
            message=f"Health check failures: {', '.join(failures[:5])}",
            details={"failures": failures[:5]},
        ))

    def alert_pipeline_error(self, mode: str, error: str):
        self.alert(AlertEvent(
            level="critical",
            category="pipeline_error",
            message=f"Pipeline '{mode}' failed: {error[:200]}",
            details={"mode": mode, "error": error[:200]},
        ))


# Ensure requests is imported at module level for webhook
import requests  # noqa: E402, F811
