"""Tests for AlertManager."""

import os
import sys
import json
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

from alert import AlertManager, AlertEvent


class TestAlertManager(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp()
        self.mgr = AlertManager(data_dir=self.tmpdir)

    def test_alert_prints_when_no_webhook(self):
        """Without webhook URL, alert should print to stdout."""
        event = AlertEvent(level="warning", category="test", message="test alert")
        result = self.mgr.alert(event)
        self.assertTrue(result)

    def test_cooldown_file_persisted(self):
        """Cooldowns should be saved to disk."""
        event = AlertEvent(level="critical", category="api_failure", message="test")
        self.mgr.alert(event)

        cooldown_path = os.path.join(self.tmpdir, "alert-cooldowns.json")
        self.assertTrue(os.path.exists(cooldown_path))

        with open(cooldown_path, "r") as f:
            data = json.load(f)
        self.assertIn("critical:api_failure", data)

    def test_cooldown_prevents_duplicate(self):
        """Same alert within cooldown should be skipped."""
        event = AlertEvent(level="critical", category="test_cat", message="dup test")
        first = self.mgr.alert(event)
        second = self.mgr.alert(event)

        self.assertTrue(first)
        self.assertFalse(second)

    def test_api_failure_warning_below_three(self):
        """Fewer than 3 failures => warning level."""
        calls = []
        original_alert = self.mgr.alert
        def capture(event):
            calls.append(event)
            return original_alert(event)
        self.mgr.alert = capture

        self.mgr.alert_api_failure("data_api", "timeout", 2)
        self.assertEqual(calls[-1].level, "warning")

    def test_api_failure_critical_at_three_plus(self):
        """3+ failures => critical level."""
        calls = []
        original_alert = self.mgr.alert
        def capture(event):
            calls.append(event)
            return original_alert(event)
        self.mgr.alert = capture

        self.mgr.alert_api_failure("data_api", "timeout", 3)
        self.assertEqual(calls[-1].level, "critical")

    def test_candidate_shrink_critical_below_ten(self):
        """Pool < 10 => critical."""
        calls = []
        original_alert = self.mgr.alert
        def capture(event):
            calls.append(event)
            return original_alert(event)
        self.mgr.alert = capture

        self.mgr.alert_candidate_shrink(5, expected=50)
        self.assertEqual(calls[-1].level, "critical")

    def test_candidate_shrink_warning_below_fifty(self):
        """Pool < 50 but >= 10 => warning."""
        calls = []
        original_alert = self.mgr.alert
        def capture(event):
            calls.append(event)
            return original_alert(event)
        self.mgr.alert = capture

        self.mgr.alert_candidate_shrink(25, expected=50)
        self.assertEqual(calls[-1].level, "warning")

    def test_health_check_warning(self):
        """Health check failures => warning."""
        calls = []
        original_alert = self.mgr.alert
        def capture(event):
            calls.append(event)
            return original_alert(event)
        self.mgr.alert = capture

        self.mgr.alert_health_check(["candidate_pool_json: missing"])
        self.assertEqual(calls[-1].level, "warning")

    def test_pipeline_error_critical(self):
        """Pipeline error => critical."""
        calls = []
        original_alert = self.mgr.alert
        def capture(event):
            calls.append(event)
            return original_alert(event)
        self.mgr.alert = capture

        self.mgr.alert_pipeline_error("candidate-refresh", "scoring produced no candidates")
        self.assertEqual(calls[-1].level, "critical")


if __name__ == "__main__":
    unittest.main()
