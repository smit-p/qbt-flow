#!/usr/bin/env python3
"""
test_qbt_flow.py
Unit tests for qbt_flow.py — stdlib only (unittest + unittest.mock).
"""

import itertools
import json
import os
import subprocess
import sys
import threading
import unittest
from email.message import Message
from typing import Optional
from unittest.mock import MagicMock, patch
from pathlib import Path
from urllib.error import URLError, HTTPError

# ---------------------------------------------------------------------------
# Bootstrap: set required env vars before module import so config
# loading doesn't fail or read from a live config.env on disk.
# ---------------------------------------------------------------------------
os.environ["PLEX_TOKEN"] = "test-token"
os.environ["QBT_INSTANCES"] = "localhost:8080:admin:adminadmin"
os.environ["LOG_FILE"] = os.devnull  # keep test noise out of throttle.log

sys.path.insert(0, str(Path(__file__).parent))
import qbt_flow as m  # noqa: E402  (import after env setup)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_response(body: bytes, status: int = 200, headers: Optional[dict] = None):
    """Return a mock that behaves as an open urllib response (context manager)."""
    resp = MagicMock()
    resp.read.return_value = body
    resp.status = status
    header_dict = headers or {}
    resp.headers.get = lambda key, default="": header_dict.get(key, default)
    resp.__enter__ = lambda s: s
    resp.__exit__ = MagicMock(return_value=False)
    return resp


def _json_response(obj):
    """Mock urlopen response carrying a JSON body."""
    return _make_response(json.dumps(obj).encode())


# ---------------------------------------------------------------------------
# _parse_qbt_instances
# ---------------------------------------------------------------------------

class TestParseQbtInstances(unittest.TestCase):
    def test_basic_http(self):
        with patch.dict(os.environ, {"QBT_INSTANCES": "myhost:9090:admin:secret"}):
            r = m._parse_instances(os.environ.get("QBT_INSTANCES", ""), "QBT_INSTANCES")
        self.assertEqual(r, [("myhost", 9090, "admin", "secret", "http")])

    def test_https_scheme(self):
        with patch.dict(os.environ, {"QBT_INSTANCES": "myhost:8443:admin:secret:https"}):
            r = m._parse_instances(os.environ.get("QBT_INSTANCES", ""), "QBT_INSTANCES")
        self.assertEqual(r[0], ("myhost", 8443, "admin", "secret", "https"))

    def test_multiple_instances(self):
        with patch.dict(os.environ, {"QBT_INSTANCES": "h1:8080:u:p,h2:8081:u2:p2"}):
            r = m._parse_instances(os.environ.get("QBT_INSTANCES", ""), "QBT_INSTANCES")
        self.assertEqual(len(r), 2)
        self.assertEqual(r[0][0], "h1")
        self.assertEqual(r[1][0], "h2")

    def test_invalid_entry_skipped(self):
        with patch.dict(os.environ, {"QBT_INSTANCES": "badentry"}):
            r = m._parse_instances(os.environ.get("QBT_INSTANCES", ""), "QBT_INSTANCES")
        self.assertEqual(r, [])

    def test_invalid_scheme_falls_back_to_http(self):
        with patch.dict(os.environ, {"QBT_INSTANCES": "h:80:u:p:ftp"}):
            r = m._parse_instances(os.environ.get("QBT_INSTANCES", ""), "QBT_INSTANCES")
        self.assertEqual(r[0][4], "http")

    def test_mixed_valid_and_invalid(self):
        with patch.dict(os.environ, {"QBT_INSTANCES": "good:8080:u:p,bad"}):
            r = m._parse_instances(os.environ.get("QBT_INSTANCES", ""), "QBT_INSTANCES")
        self.assertEqual(len(r), 1)
        self.assertEqual(r[0][0], "good")

    def test_password_with_colon(self):
        # password field consumes everything after 3rd colon
        with patch.dict(os.environ, {"QBT_INSTANCES": "h:8080:user:pa:ss:word"}):
            r = m._parse_instances(os.environ.get("QBT_INSTANCES", ""), "QBT_INSTANCES")
        # parts[3] = "pa", parts[4] = "ss:word" — scheme is invalid, falls back to http
        self.assertEqual(len(r), 1)

    def test_trailing_comma_ignored(self):
        with patch.dict(os.environ, {"QBT_INSTANCES": "h1:8080:u:p,"}):
            r = m._parse_instances(os.environ.get("QBT_INSTANCES", ""), "QBT_INSTANCES")
        self.assertEqual(len(r), 1)


# ---------------------------------------------------------------------------
# _parse_speed
# ---------------------------------------------------------------------------

class TestParseSpeed(unittest.TestCase):
    # -- Bits per second (ISP-style) --
    def test_gbps(self):
        self.assertEqual(m._parse_speed("1Gbps"), 1_000_000_000)

    def test_mbps(self):
        self.assertEqual(m._parse_speed("500Mbps"), 500_000_000)

    def test_kbps(self):
        self.assertEqual(m._parse_speed("8000Kbps"), 8_000_000)

    def test_bps(self):
        self.assertEqual(m._parse_speed("1000bps"), 1000)

    # -- Bytes per second (app-style) --
    def test_mb_per_sec(self):
        self.assertEqual(m._parse_speed("10MB/s"), 10 * 1024 * 1024)

    def test_kb_per_sec(self):
        self.assertEqual(m._parse_speed("512KB/s"), 512 * 1024)

    def test_gb_per_sec(self):
        self.assertEqual(m._parse_speed("1GB/s"), 1024**3)

    # -- Case insensitivity --
    def test_case_insensitive(self):
        self.assertEqual(m._parse_speed("1gbps"), 1_000_000_000)
        self.assertEqual(m._parse_speed("10mb/s"), 10 * 1024 * 1024)

    # -- Plain numbers (backward compat) --
    def test_plain_int(self):
        self.assertEqual(m._parse_speed("1000000000"), 1_000_000_000)

    def test_plain_float(self):
        self.assertEqual(m._parse_speed("1.5"), 1.5)

    def test_numeric_passthrough(self):
        self.assertEqual(m._parse_speed(500_000_000), 500_000_000)

    # -- Edge cases --
    def test_empty_string(self):
        self.assertEqual(m._parse_speed(""), 0)

    def test_whitespace(self):
        self.assertEqual(m._parse_speed("  500Mbps  "), 500_000_000)

    def test_fractional_with_suffix(self):
        self.assertEqual(m._parse_speed("1.5Gbps"), 1_500_000_000)

    def test_unrecognised_suffix_returns_zero(self):
        self.assertEqual(m._parse_speed("10xyz"), 0)

    # -- as_bits: byte-suffixed totals normalise to bits (bug fix) --
    def test_as_bits_converts_byte_suffix(self):
        # 125 MB/s == 125 * 1024^2 bytes/s == that * 8 bits/s ≈ 1 Gbps
        self.assertEqual(m._parse_speed("125MB/s", as_bits=True), 125 * 1024 * 1024 * 8)

    def test_as_bits_leaves_bit_suffix_untouched(self):
        self.assertEqual(m._parse_speed("1Gbps", as_bits=True), 1_000_000_000)

    def test_as_bits_leaves_plain_number_untouched(self):
        # Plain numbers are already bits/sec by contract.
        self.assertEqual(m._parse_speed("1000000000", as_bits=True), 1_000_000_000)

    def test_byte_and_bit_totals_are_equivalent(self):
        # The README lists these as equivalent ways to say ~1 Gbps.
        gbps = m._parse_speed("1Gbps", as_bits=True)
        mbs = m._parse_speed("125MB/s", as_bits=True)
        self.assertAlmostEqual(mbs / gbps, 1.0, delta=0.05)


class TestEnvSpeed(unittest.TestCase):
    """Verify _env_speed reads key and falls back to default."""

    def test_env_var_with_suffix(self):
        with patch.dict(os.environ, {"TOTAL_BANDWIDTH": "500Mbps"}, clear=False):
            val = m._env_speed("TOTAL_BANDWIDTH", 1_000_000_000)
        self.assertEqual(val, 500_000_000)

    def test_env_var_plain_number(self):
        with patch.dict(os.environ, {"TOTAL_BANDWIDTH": "100000000"}, clear=False):
            val = m._env_speed("TOTAL_BANDWIDTH", 1_000_000_000)
        self.assertEqual(val, 100_000_000)

    def test_default_used(self):
        env = os.environ.copy()
        env.pop("TOTAL_BANDWIDTH", None)
        with patch.dict(os.environ, env, clear=True):
            val = m._env_speed("TOTAL_BANDWIDTH", 1_000_000_000)
        self.assertEqual(val, 1_000_000_000)


# ---------------------------------------------------------------------------
# calculate_limits
# ---------------------------------------------------------------------------

class TestCalculateLimits(unittest.TestCase):
    def setUp(self):
        m.TOTAL_BANDWIDTH_BPS   = 1_000_000_000   # 1 Gbps download
        m.TOTAL_UPLOAD_BPS      = 1_000_000_000   # same upload by default
        m.QBT_HEADROOM_FRACTION = 0.8
        m.QBT_UPLOAD_FRACTION   = 0.9
        m.STREAM_OVERHEAD_FACTOR  = 1.25
        m.MIN_QBT_DL_BYTES = 10 * 1024 * 1024   # 10 MB/s
        m.MIN_QBT_UL_BYTES =  5 * 1024 * 1024   #  5 MB/s

    def test_zero_plex_bitrate_full_bandwidth(self):
        dl, ul, _ = m.calculate_limits(1, 0)
        self.assertEqual(dl, int(1_000_000_000 * 0.8 / 8))
        self.assertEqual(ul, int(1_000_000_000 * 0.9 / 8))

    def test_plex_overhead_applied(self):
        plex_bps = 100_000_000  # 100 Mbps
        dl, ul, _ = m.calculate_limits(1, plex_bps)
        reserved = 100_000_000 * 1.25   # 125 Mbps
        remaining = 1_000_000_000 - reserved
        self.assertEqual(dl, int(remaining * 0.8 / 8))

    def test_min_floor_applied_on_massive_stream(self):
        dl, ul, _ = m.calculate_limits(1, 10_000_000_000_000)  # absurdly huge
        self.assertEqual(dl, m.MIN_QBT_DL_BYTES)
        self.assertEqual(ul, m.MIN_QBT_UL_BYTES)

    def test_asymmetric_bandwidth(self):
        m.TOTAL_UPLOAD_BPS = 50_000_000   # 50 Mbps up, 1 Gbps down
        dl, ul, _ = m.calculate_limits(1, 0)
        self.assertEqual(dl, int(1_000_000_000 * 0.8 / 8))
        self.assertEqual(ul, int(50_000_000 * 0.9 / 8))

    def test_detail_contains_stream_count(self):
        _, _, detail = m.calculate_limits(3, 50_000_000)
        self.assertIn("3 stream(s)", detail)

    def test_detail_contains_remaining_bandwidth(self):
        _, _, detail = m.calculate_limits(1, 0)
        self.assertIn("remaining DL", detail)
        self.assertIn("UL", detail)

    def test_multiple_streams_bitrates_sum(self):
        # calculate_limits receives already-summed bps from get_plex_sessions
        dl1, _, _ = m.calculate_limits(2, 200_000_000)
        dl2, _, _ = m.calculate_limits(1, 200_000_000)
        self.assertEqual(dl1, dl2)  # sum is the same regardless of stream count passed


# ---------------------------------------------------------------------------
# apply_limits
# ---------------------------------------------------------------------------

class TestApplyLimits(unittest.TestCase):
    def setUp(self):
        m.last_dl_limit = None
        m.last_ul_limit = None
        m.last_racing_active = None
        m.last_detail = None
        m.last_activity = {}
        m.last_alt_skipped = False
        m.last_apply_failed = False
        m.DRY_RUN = False
        m.QBT_SPLIT_BETWEEN_INSTANCES = True
        m.QBT_DYNAMIC_SPLIT = False
        m.QBT_RESPECT_ALT_LIMITS = False
        m.RACING_WINDOW_ENABLED = False
        m.MIN_QBT_DL_BYTES = 10 * 1024 * 1024
        m.MIN_QBT_UL_BYTES =  5 * 1024 * 1024

    def tearDown(self):
        m.last_dl_limit = None
        m.last_ul_limit = None
        m.last_racing_active = None
        m.last_detail = None
        m.last_activity = {}
        m.last_alt_skipped = False
        m.last_apply_failed = False
        m.DRY_RUN = False
        m.QBT_DYNAMIC_SPLIT = False
        m.QBT_RESPECT_ALT_LIMITS = False
        m.RACING_WINDOW_ENABLED = False

    def _make_client(self, success=True):
        client = MagicMock()
        client.ensure_logged_in.return_value = True
        client.set_speed_limits.return_value = success
        client.base = "http://localhost:8080"
        client.cookie = "SID=test"
        return client

    def test_sets_limits_on_single_client(self):
        client = self._make_client()
        with patch.object(m, 'clients', [client]):
            m.apply_limits(50 * 1024 * 1024, 25 * 1024 * 1024, "THROTTLE")
        client.set_speed_limits.assert_called_once_with(50 * 1024 * 1024, 25 * 1024 * 1024)

    def test_skips_when_limits_unchanged(self):
        client = self._make_client()
        m.last_dl_limit = 50 * 1024 * 1024
        m.last_ul_limit = 25 * 1024 * 1024
        m.last_racing_active = False  # same state as current (racing disabled)
        m.last_detail = "1 stream(s), using ~5 Mbps"
        with patch.object(m, 'clients', [client]):
            m.apply_limits(50 * 1024 * 1024, 25 * 1024 * 1024, "THROTTLE",
                           detail="1 stream(s), using ~5 Mbps")
        client.set_speed_limits.assert_not_called()

    def test_reapplies_when_detail_changes(self):
        """Stream count change should trigger re-apply even if byte limits are similar."""
        client = self._make_client()
        m.last_dl_limit = 50 * 1024 * 1024
        m.last_ul_limit = 25 * 1024 * 1024
        m.last_racing_active = False
        m.last_detail = "1 stream(s), using ~5 Mbps"
        with patch.object(m, 'clients', [client]):
            m.apply_limits(50 * 1024 * 1024, 25 * 1024 * 1024, "THROTTLE",
                           detail="2 stream(s), using ~5 Mbps")
        client.set_speed_limits.assert_called_once()

    def test_applies_when_limits_change_by_more_than_1_pct(self):
        client = self._make_client()
        m.last_dl_limit = 50 * 1024 * 1024
        m.last_ul_limit = 25 * 1024 * 1024
        # 5% change — should trigger update
        new_dl = int(50 * 1024 * 1024 * 1.05)
        with patch.object(m, 'clients', [client]):
            m.apply_limits(new_dl, 25 * 1024 * 1024, "THROTTLE")
        client.set_speed_limits.assert_called_once()

    def test_force_bypasses_tolerance_check(self):
        client = self._make_client()
        m.last_dl_limit = 50 * 1024 * 1024
        m.last_ul_limit = 25 * 1024 * 1024
        with patch.object(m, 'clients', [client]):
            m.apply_limits(50 * 1024 * 1024, 25 * 1024 * 1024, "SHUTDOWN", force=True)
        client.set_speed_limits.assert_called_once()

    def test_split_between_two_instances(self):
        m.QBT_SPLIT_BETWEEN_INSTANCES = True
        c1, c2 = self._make_client(), self._make_client()
        dl = 100 * 1024 * 1024
        ul = 50 * 1024 * 1024
        with patch.object(m, 'clients', [c1, c2]):
            m.apply_limits(dl, ul, "THROTTLE")
        c1.set_speed_limits.assert_called_once_with(dl // 2, ul // 2)
        c2.set_speed_limits.assert_called_once_with(dl // 2, ul // 2)

    def test_no_split_when_disabled(self):
        m.QBT_SPLIT_BETWEEN_INSTANCES = False
        c1, c2 = self._make_client(), self._make_client()
        dl = 100 * 1024 * 1024
        ul = 50 * 1024 * 1024
        with patch.object(m, 'clients', [c1, c2]):
            m.apply_limits(dl, ul, "THROTTLE")
        c1.set_speed_limits.assert_called_once_with(dl, ul)
        c2.set_speed_limits.assert_called_once_with(dl, ul)

    def test_no_split_for_single_instance(self):
        m.QBT_SPLIT_BETWEEN_INSTANCES = True
        c = self._make_client()
        dl = 100 * 1024 * 1024
        ul = 50 * 1024 * 1024
        with patch.object(m, 'clients', [c]):
            m.apply_limits(dl, ul, "THROTTLE")
        c.set_speed_limits.assert_called_once_with(dl, ul)

    def test_split_ul_when_dl_is_unlimited(self):
        """When DL is unlimited (0) but UL has a budget, UL must still be split."""
        m.QBT_SPLIT_BETWEEN_INSTANCES = True
        c1, c2 = self._make_client(), self._make_client()
        ul = 50 * 1024 * 1024
        with patch.object(m, 'clients', [c1, c2]):
            m.apply_limits(0, ul, "THROTTLE")
        # DL stays 0 (unlimited) for each; UL is halved
        c1.set_speed_limits.assert_called_once_with(0, ul // 2)
        c2.set_speed_limits.assert_called_once_with(0, ul // 2)

    def test_split_both_unlimited_stays_unlimited(self):
        """When both DL and UL are 0 (NORMAL), each instance gets (0, 0)."""
        m.QBT_SPLIT_BETWEEN_INSTANCES = True
        c1, c2 = self._make_client(), self._make_client()
        with patch.object(m, 'clients', [c1, c2]):
            m.apply_limits(0, 0, "NORMAL")
        c1.set_speed_limits.assert_called_once_with(0, 0)
        c2.set_speed_limits.assert_called_once_with(0, 0)

    def test_dry_run_skips_api_calls(self):
        m.DRY_RUN = True
        client = self._make_client()
        with patch.object(m, 'clients', [client]):
            m.apply_limits(50 * 1024 * 1024, 25 * 1024 * 1024, "THROTTLE")
        client.set_speed_limits.assert_not_called()
        client.ensure_logged_in.assert_not_called()

    def test_dry_run_zero_shows_unlimited(self):
        m.DRY_RUN = True
        client = self._make_client()
        # Should not raise — just log
        with patch.object(m, 'clients', [client]):
            m.apply_limits(0, 0, "NORMAL")

    def test_failed_set_clears_cookie(self):
        client = self._make_client(success=False)
        with patch.object(m, 'clients', [client]):
            m.apply_limits(50 * 1024 * 1024, 25 * 1024 * 1024, "THROTTLE")
        self.assertIsNone(client.cookie)

    def test_login_failure_skips_client(self):
        client = self._make_client()
        client.ensure_logged_in.return_value = False
        with patch.object(m, 'clients', [client]):
            m.apply_limits(50 * 1024 * 1024, 25 * 1024 * 1024, "THROTTLE")
        client.set_speed_limits.assert_not_called()

    def test_last_limits_updated_after_apply(self):
        client = self._make_client()
        dl = 50 * 1024 * 1024
        ul = 25 * 1024 * 1024
        with patch.object(m, 'clients', [client]):
            m.apply_limits(dl, ul, "THROTTLE")
        self.assertEqual(m.last_dl_limit, dl)
        self.assertEqual(m.last_ul_limit, ul)

    def test_failed_set_retries_next_cycle_despite_unchanged_limits(self):
        """Regression: a failed set_speed_limits promised 'will retry next
        cycle', but the tolerance check used to short-circuit that retry
        when the budget was steady — leaving the instance unthrottled."""
        dl = 50 * 1024 * 1024
        ul = 25 * 1024 * 1024
        c1 = self._make_client(success=False)
        with patch.object(m, 'clients', [c1]):
            m.apply_limits(dl, ul, "THROTTLE", detail="1 stream(s)")
        self.assertTrue(m.last_apply_failed)
        # Next cycle: identical budget/detail — retry must still happen.
        c2 = self._make_client(success=True)
        with patch.object(m, 'clients', [c2]):
            m.apply_limits(dl, ul, "THROTTLE", detail="1 stream(s)")
        c2.set_speed_limits.assert_called_once_with(dl, ul)
        self.assertFalse(m.last_apply_failed)

    def test_failed_login_retries_next_cycle_despite_unchanged_limits(self):
        """Same as above for the ensure_logged_in() failure path."""
        dl = 50 * 1024 * 1024
        ul = 25 * 1024 * 1024
        c1 = self._make_client()
        c1.ensure_logged_in.return_value = False
        with patch.object(m, 'clients', [c1]):
            m.apply_limits(dl, ul, "THROTTLE", detail="1 stream(s)")
        self.assertTrue(m.last_apply_failed)
        c2 = self._make_client()
        with patch.object(m, 'clients', [c2]):
            m.apply_limits(dl, ul, "THROTTLE", detail="1 stream(s)")
        c2.set_speed_limits.assert_called_once_with(dl, ul)
        self.assertFalse(m.last_apply_failed)

    def test_successful_apply_still_short_circuits_next_cycle(self):
        """The tolerance skip must remain intact after a fully successful
        cycle (no needless API churn)."""
        dl = 50 * 1024 * 1024
        ul = 25 * 1024 * 1024
        c1 = self._make_client()
        with patch.object(m, 'clients', [c1]):
            m.apply_limits(dl, ul, "THROTTLE", detail="1 stream(s)")
        c2 = self._make_client()
        with patch.object(m, 'clients', [c2]):
            m.apply_limits(dl, ul, "THROTTLE", detail="1 stream(s)")
        c2.set_speed_limits.assert_not_called()

    def test_alt_limits_skip_when_respect_enabled(self):
        """When QBT_RESPECT_ALT_LIMITS is on and alt limits are active,
        the instance's limits are left untouched."""
        m.QBT_RESPECT_ALT_LIMITS = True
        client = self._make_client()
        client.is_alt_limits_active.return_value = True
        with patch.object(m, 'clients', [client]):
            m.apply_limits(50 * 1024 * 1024, 25 * 1024 * 1024, "THROTTLE")
        client.set_speed_limits.assert_not_called()
        self.assertTrue(m.last_alt_skipped)

    def test_alt_limits_applied_when_inactive(self):
        """Respect enabled but alt limits off — limits are applied normally."""
        m.QBT_RESPECT_ALT_LIMITS = True
        client = self._make_client()
        client.is_alt_limits_active.return_value = False
        with patch.object(m, 'clients', [client]):
            m.apply_limits(50 * 1024 * 1024, 25 * 1024 * 1024, "THROTTLE")
        client.set_speed_limits.assert_called_once_with(50 * 1024 * 1024, 25 * 1024 * 1024)
        self.assertFalse(m.last_alt_skipped)

    def test_alt_limits_not_checked_when_respect_disabled(self):
        """Default behaviour: alt-limit state is never queried."""
        m.QBT_RESPECT_ALT_LIMITS = False
        client = self._make_client()
        with patch.object(m, 'clients', [client]):
            m.apply_limits(50 * 1024 * 1024, 25 * 1024 * 1024, "THROTTLE")
        client.is_alt_limits_active.assert_not_called()
        client.set_speed_limits.assert_called_once()

    def test_alt_skip_forces_reapply_next_cycle(self):
        """After an alt-limit skip, the tolerance check must not short-circuit
        the next cycle, so a re-push happens once alt limits are turned off."""
        m.QBT_RESPECT_ALT_LIMITS = True
        dl = 50 * 1024 * 1024
        ul = 25 * 1024 * 1024
        # Cycle 1: alt limits active -> skipped, nothing set.
        client = self._make_client()
        client.is_alt_limits_active.return_value = True
        with patch.object(m, 'clients', [client]):
            m.apply_limits(dl, ul, "THROTTLE",
                           detail="1 stream(s), using ~5 Mbps")
        self.assertTrue(m.last_alt_skipped)
        # Cycle 2: same budget/detail but alt limits now off. Despite the
        # unchanged budget, limits must be re-pushed (not skipped by tolerance).
        client2 = self._make_client()
        client2.is_alt_limits_active.return_value = False
        with patch.object(m, 'clients', [client2]):
            m.apply_limits(dl, ul, "THROTTLE",
                           detail="1 stream(s), using ~5 Mbps")
        client2.set_speed_limits.assert_called_once_with(dl, ul)
        self.assertFalse(m.last_alt_skipped)


# ---------------------------------------------------------------------------
# QbtClient.login
# ---------------------------------------------------------------------------

class TestQbtClientLogin(unittest.TestCase):
    def _make_client(self):
        return m.QbtClient("localhost", 8080, "admin", "password")

    def test_login_extracts_sid_cookie(self):
        resp = _make_response(b"Ok", headers={"Set-Cookie": "SID=abc123; Path=/"})
        with patch("qbt_flow.urlopen", return_value=resp):
            c = self._make_client()
            ok = c.login()
        self.assertTrue(ok)
        self.assertEqual(c.cookie, "SID=abc123")

    def test_login_extracts_qbt_sid_cookie_v42(self):
        resp = _make_response(b"Ok", headers={"Set-Cookie": "QBT_SID_=xyz789; Path=/; HttpOnly; SameSite=Strict"})
        with patch("qbt_flow.urlopen", return_value=resp):
            c = self._make_client()
            ok = c.login()
        self.assertTrue(ok)
        self.assertEqual(c.cookie, "QBT_SID_=xyz789")

    def test_login_fails_when_no_sid_in_response(self):
        resp = _make_response(b"Ok", headers={"Set-Cookie": "Path=/"})
        with patch("qbt_flow.urlopen", return_value=resp):
            c = self._make_client()
            ok = c.login()
        self.assertFalse(ok)
        self.assertIsNone(c.cookie)

    def test_login_fails_on_urlerror(self):
        with patch("qbt_flow.urlopen", side_effect=URLError("refused")):
            c = self._make_client()
            ok = c.login()
        self.assertFalse(ok)
        self.assertIsNone(c.cookie)

    def test_login_fails_on_httperror(self):
        with patch("qbt_flow.urlopen", side_effect=HTTPError("", 401, "Unauthorized", Message(), None)):
            c = self._make_client()
            ok = c.login()
        self.assertFalse(ok)

    def test_ensure_logged_in_calls_login_when_no_cookie(self):
        c = self._make_client()
        c.cookie = None
        with patch.object(c, "login", return_value=True) as mock_login:
            result = c.ensure_logged_in()
        mock_login.assert_called_once()
        self.assertTrue(result)

    def test_ensure_logged_in_skips_login_when_cookie_exists(self):
        c = self._make_client()
        c.cookie = "SID=existing"
        with patch.object(c, "login") as mock_login:
            result = c.ensure_logged_in()
        mock_login.assert_not_called()
        self.assertTrue(result)

    def test_https_base_url(self):
        c = m.QbtClient("myserver", 8443, "admin", "pass", "https")
        self.assertEqual(c.base, "https://myserver:8443")

    def test_http_base_url(self):
        c = m.QbtClient("myserver", 8080, "admin", "pass", "http")
        self.assertEqual(c.base, "http://myserver:8080")


# ---------------------------------------------------------------------------
# QbtClient.set_speed_limits (re-login retry)
# ---------------------------------------------------------------------------

class TestQbtClientSetSpeedLimits(unittest.TestCase):
    def _make_client(self):
        c = m.QbtClient("localhost", 8080, "admin", "password")
        c.cookie = "SID=existing"
        return c

    def test_success_returns_true(self):
        resp = _make_response(b"", status=200)
        with patch("qbt_flow.urlopen", return_value=resp):
            c = self._make_client()
            ok = c.set_speed_limits(1024, 512)
        self.assertTrue(ok)

    def test_retry_after_auth_expiry(self):
        """Simulates: 2 POST fails → re-login → 2 POST succeed."""
        login_resp = _make_response(b"Ok", headers={"Set-Cookie": "SID=newtoken; Path=/"})
        success_resp = _make_response(b"", status=200)
        side = [URLError("auth"), URLError("auth"), login_resp, success_resp, success_resp]
        with patch("qbt_flow.urlopen", side_effect=side):
            c = self._make_client()
            ok = c.set_speed_limits(1024, 512)
        self.assertTrue(ok)
        self.assertEqual(c.cookie, "SID=newtoken")

    def test_no_retry_when_no_cookie(self):
        """If there's no cookie, don't attempt re-login on failure."""
        with patch("qbt_flow.urlopen", side_effect=URLError("error")):
            c = self._make_client()
            c.cookie = None
            ok = c.set_speed_limits(1024, 512)
        self.assertFalse(ok)

    def test_returns_false_when_retry_also_fails(self):
        login_resp = _make_response(b"Ok", headers={"Set-Cookie": "SID=newtoken; Path=/"})
        side = [URLError("auth"), URLError("auth"), login_resp, URLError("still broken"), URLError("still broken")]
        with patch("qbt_flow.urlopen", side_effect=side):
            c = self._make_client()
            ok = c.set_speed_limits(1024, 512)
        self.assertFalse(ok)


# ---------------------------------------------------------------------------
# QbtClient._get_json  /  get_torrent_activity
# ---------------------------------------------------------------------------

class TestQbtClientGetJson(unittest.TestCase):
    def _make_client(self):
        c = m.QbtClient("localhost", 8080, "admin", "password")
        c.cookie = "SID=existing"
        return c

    def test_success_returns_parsed_json(self):
        body = json.dumps([{"name": "torrent1"}, {"name": "torrent2"}]).encode()
        with patch("qbt_flow.urlopen", return_value=_make_response(body)):
            c = self._make_client()
            result = c._get_json("/api/v2/torrents/info?filter=downloading")
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0]["name"], "torrent1")

    def test_empty_list_returns_empty_list(self):
        body = json.dumps([]).encode()
        with patch("qbt_flow.urlopen", return_value=_make_response(body)):
            c = self._make_client()
            result = c._get_json("/api/v2/torrents/info?filter=downloading")
        self.assertEqual(result, [])

    def test_urlerror_returns_none(self):
        with patch("qbt_flow.urlopen", side_effect=URLError("timeout")):
            c = self._make_client()
            result = c._get_json("/api/v2/torrents/info?filter=downloading")
        self.assertIsNone(result)

    def test_auth_expired_relogs_and_retries(self):
        """403 HTTPError triggers re-login and a second attempt."""
        err_403 = HTTPError("", 403, "Forbidden", Message(), None)
        login_resp = _make_response(b"Ok", headers={"Set-Cookie": "SID=newtoken; Path=/"})
        body = json.dumps([{"name": "t"}]).encode()
        success_resp = _make_response(body)
        with patch("qbt_flow.urlopen", side_effect=[err_403, login_resp, success_resp]):
            c = self._make_client()
            result = c._get_json("/api/v2/torrents/info?filter=downloading")
        self.assertEqual(len(result), 1)
        self.assertEqual(c.cookie, "SID=newtoken")

    def test_403_retry_also_fails_returns_none(self):
        err_403 = HTTPError("", 403, "Forbidden", Message(), None)
        login_resp = _make_response(b"Ok", headers={"Set-Cookie": "SID=newtoken; Path=/"})
        with patch("qbt_flow.urlopen", side_effect=[err_403, login_resp, URLError("still broken")]):
            c = self._make_client()
            result = c._get_json("/api/v2/torrents/info?filter=downloading")
        self.assertIsNone(result)


class TestQbtClientAltLimitsActive(unittest.TestCase):
    def _make_client(self):
        c = m.QbtClient("localhost", 8080, "admin", "password")
        c.cookie = "SID=existing"
        return c

    def test_returns_true_when_mode_is_one(self):
        resp = _make_response(b"1")
        with patch("qbt_flow.urlopen", return_value=resp):
            self.assertTrue(self._make_client().is_alt_limits_active())

    def test_returns_false_when_mode_is_zero(self):
        resp = _make_response(b"0")
        with patch("qbt_flow.urlopen", return_value=resp):
            self.assertFalse(self._make_client().is_alt_limits_active())

    def test_returns_false_on_query_failure(self):
        """Fail-open: an unreachable/erroring instance must not be treated
        as having alt limits active (limits still get applied)."""
        with patch("qbt_flow.urlopen", side_effect=URLError("boom")):
            self.assertFalse(self._make_client().is_alt_limits_active())


class TestQbtClientGetTorrentActivity(unittest.TestCase):
    def _make_client(self):
        c = m.QbtClient("localhost", 8080, "admin", "password")
        c.cookie = "SID=existing"
        return c

    def _resp(self, torrents):
        return _make_response(json.dumps(torrents).encode())

    def test_counts_normal_active_torrents(self):
        dl = [{"state": "downloading", "dlspeed": 1024 * 1024}]
        ul = [{"state": "uploading", "upspeed": 512 * 1024},
              {"state": "uploading", "upspeed": 256 * 1024}]
        with patch("qbt_flow.urlopen", side_effect=[self._resp(dl), self._resp(ul)]):
            result = self._make_client().get_torrent_activity()
        self.assertEqual(result, (1, 2))

    def test_excludes_stalled_dl(self):
        dl = [{"state": "stalledDL", "dlspeed": 0},
              {"state": "downloading", "dlspeed": 500 * 1024}]
        ul = [{"state": "uploading", "upspeed": 100}]
        with patch("qbt_flow.urlopen", side_effect=[self._resp(dl), self._resp(ul)]):
            result = self._make_client().get_torrent_activity()
        self.assertEqual(result, (1, 1))

    def test_excludes_stalled_ul(self):
        dl = [{"state": "downloading", "dlspeed": 100}]
        ul = [{"state": "stalledUP", "upspeed": 0},
              {"state": "uploading", "upspeed": 100}]
        with patch("qbt_flow.urlopen", side_effect=[self._resp(dl), self._resp(ul)]):
            result = self._make_client().get_torrent_activity()
        self.assertEqual(result, (1, 1))

    def test_excludes_torrents_below_threshold(self):
        threshold = 500 * 1024  # 500 KB/s
        dl = [{"state": "downloading", "dlspeed": 100 * 1024},   # below
              {"state": "downloading", "dlspeed": 1024 * 1024}]  # above
        ul = [{"state": "uploading", "upspeed": 10 * 1024},      # below
              {"state": "uploading", "upspeed": 600 * 1024}]     # above
        with patch("qbt_flow.urlopen", side_effect=[self._resp(dl), self._resp(ul)]):
            result = self._make_client().get_torrent_activity(threshold, threshold)
        self.assertEqual(result, (1, 1))

    def test_stalled_excluded_even_if_has_speed(self):
        """A stalledDL torrent should be excluded regardless of its speed value."""
        dl = [{"state": "stalledDL", "dlspeed": 999 * 1024}]
        ul = [{"state": "stalledUP", "upspeed": 999 * 1024}]
        with patch("qbt_flow.urlopen", side_effect=[self._resp(dl), self._resp(ul)]):
            result = self._make_client().get_torrent_activity(0, 0)
        self.assertEqual(result, (0, 0))

    def test_returns_none_when_dl_query_fails(self):
        with patch("qbt_flow.urlopen", side_effect=URLError("timeout")):
            result = self._make_client().get_torrent_activity()
        self.assertIsNone(result)

    def test_returns_none_when_ul_query_fails(self):
        dl_resp = self._resp([])
        with patch("qbt_flow.urlopen", side_effect=[dl_resp, URLError("timeout")]):
            result = self._make_client().get_torrent_activity()
        self.assertIsNone(result)

    def test_returns_zero_zero_when_no_active_torrents(self):
        with patch("qbt_flow.urlopen", side_effect=[self._resp([]), self._resp([])]):
            result = self._make_client().get_torrent_activity()
        self.assertEqual(result, (0, 0))


# ---------------------------------------------------------------------------
# apply_limits — dynamic split
# ---------------------------------------------------------------------------

class TestApplyLimitsDynamic(unittest.TestCase):
    """Tests for QBT_DYNAMIC_SPLIT behaviour."""

    def setUp(self):
        m.last_dl_limit = None
        m.last_ul_limit = None
        m.last_racing_active = None
        m.last_detail = None
        m.last_activity = {}
        m.DRY_RUN = False
        m.QBT_SPLIT_BETWEEN_INSTANCES = True
        m.QBT_DYNAMIC_SPLIT = True
        m.RACING_WINDOW_ENABLED = False
        m.MIN_QBT_DL_BYTES = 10 * 1024 * 1024
        m.MIN_QBT_UL_BYTES =  5 * 1024 * 1024

    def tearDown(self):
        m.last_dl_limit = None
        m.last_ul_limit = None
        m.last_racing_active = None
        m.last_detail = None
        m.last_activity = {}
        m.DRY_RUN = False
        m.QBT_DYNAMIC_SPLIT = False
        m.RACING_WINDOW_ENABLED = False

    def _make_client(self, port=8080, dl_count=0, ul_count=0, activity_ok=True):
        client = MagicMock()
        client.ensure_logged_in.return_value = True
        client.set_speed_limits.return_value = True
        client.base = f"http://localhost:{port}"
        client.cookie = "SID=test"
        if activity_ok:
            client.get_torrent_activity.return_value = (dl_count, ul_count)
        else:
            client.get_torrent_activity.return_value = None  # simulates failure
        return client

    def test_active_instance_gets_full_dl_budget(self):
        """When one instance is downloading and the other is idle,
        the active one should get the full DL budget."""
        dl = 100 * 1024 * 1024
        ul = 50 * 1024 * 1024
        active = self._make_client(8080, dl_count=3, ul_count=1)
        idle   = self._make_client(8081, dl_count=0, ul_count=0)
        with patch.object(m, 'clients', [active, idle]):
            m.apply_limits(dl, ul, "THROTTLE")
        # Active instance gets full DL budget (1 active instance)
        active.set_speed_limits.assert_called_once_with(dl, ul)
        # Idle instance gets the MIN floor
        idle.set_speed_limits.assert_called_once_with(m.MIN_QBT_DL_BYTES, m.MIN_QBT_UL_BYTES)

    def test_both_active_splits_equally(self):
        """When both instances have the same torrent count, budget is split 50/50."""
        dl = 100 * 1024 * 1024
        ul = 50 * 1024 * 1024
        c1 = self._make_client(8080, dl_count=1, ul_count=1)
        c2 = self._make_client(8081, dl_count=1, ul_count=1)
        with patch.object(m, 'clients', [c1, c2]):
            m.apply_limits(dl, ul, "THROTTLE")
        c1.set_speed_limits.assert_called_once_with(dl // 2, ul // 2)
        c2.set_speed_limits.assert_called_once_with(dl // 2, ul // 2)

    def test_proportional_split_by_torrent_count(self):
        """Budget is distributed proportionally to active torrent counts:
        3 vs 1 active downloads => 75 / 25 split."""
        dl = 100 * 1024 * 1024
        ul = 50 * 1024 * 1024
        c1 = self._make_client(8080, dl_count=3, ul_count=1)
        c2 = self._make_client(8081, dl_count=1, ul_count=3)
        with patch.object(m, 'clients', [c1, c2]):
            m.apply_limits(dl, ul, "THROTTLE")
        # DL total=4: c1 gets 3/4, c2 gets 1/4
        # UL total=4: c1 gets 1/4, c2 gets 3/4
        c1.set_speed_limits.assert_called_once_with(
            max(int(dl * 3 / 4), m.MIN_QBT_DL_BYTES),
            max(int(ul * 1 / 4), m.MIN_QBT_UL_BYTES),
        )
        c2.set_speed_limits.assert_called_once_with(
            max(int(dl * 1 / 4), m.MIN_QBT_DL_BYTES),
            max(int(ul * 3 / 4), m.MIN_QBT_UL_BYTES),
        )

    def test_dl_idle_ul_active_handled_independently(self):
        """DL and UL activity are independent: an instance can be idle for DL
        but still seeding (active UL) and vice-versa."""
        dl = 100 * 1024 * 1024
        ul = 50 * 1024 * 1024
        # c1: only downloading, not seeding
        c1 = self._make_client(8080, dl_count=1, ul_count=0)
        # c2: only seeding, not downloading
        c2 = self._make_client(8081, dl_count=0, ul_count=3)
        with patch.object(m, 'clients', [c1, c2]):
            m.apply_limits(dl, ul, "THROTTLE")
        # DL: only c1 is active → c1 gets full DL, c2 gets MIN
        # UL: only c2 is active → c2 gets full UL, c1 gets MIN
        c1_args = c1.set_speed_limits.call_args[0]
        c2_args = c2.set_speed_limits.call_args[0]
        self.assertEqual(c1_args[0], dl)              # c1 DL = full budget
        self.assertEqual(c1_args[1], m.MIN_QBT_UL_BYTES)  # c1 UL = floor
        self.assertEqual(c2_args[0], m.MIN_QBT_DL_BYTES)  # c2 DL = floor
        self.assertEqual(c2_args[1], ul)              # c2 UL = full budget

    def test_all_idle_falls_back_to_equal_split(self):
        """When all instances are idle (0 torrents), treat all as active so
        limits are still applied without locking everyone at the floor."""
        dl = 100 * 1024 * 1024
        ul = 50 * 1024 * 1024
        c1 = self._make_client(8080, dl_count=0, ul_count=0)
        c2 = self._make_client(8081, dl_count=0, ul_count=0)
        with patch.object(m, 'clients', [c1, c2]):
            m.apply_limits(dl, ul, "THROTTLE")
        # Falls back to equal split
        c1.set_speed_limits.assert_called_once_with(dl // 2, ul // 2)
        c2.set_speed_limits.assert_called_once_with(dl // 2, ul // 2)

    def test_query_failure_treats_instance_as_active(self):
        """If get_torrent_activity returns None (API error), the instance is
        treated as active (fail-open) and gets its share of the budget."""
        dl = 100 * 1024 * 1024
        ul = 50 * 1024 * 1024
        c1 = self._make_client(8080, activity_ok=False)  # query fails
        c2 = self._make_client(8081, dl_count=1, ul_count=1)
        with patch.object(m, 'clients', [c1, c2]):
            m.apply_limits(dl, ul, "THROTTLE")
        # Both treated as active → 50/50 split
        c1.set_speed_limits.assert_called_once_with(dl // 2, ul // 2)
        c2.set_speed_limits.assert_called_once_with(dl // 2, ul // 2)

    def test_activity_change_triggers_reapply_when_budget_unchanged(self):
        """If the budget doesn't change but an instance transitions from idle
        to active, limits must be re-applied (not skipped by tolerance check)."""
        dl = 100 * 1024 * 1024
        ul = 50 * 1024 * 1024
        c1 = self._make_client(8080, dl_count=1, ul_count=1)
        c2 = self._make_client(8081, dl_count=0, ul_count=0)

        # First call: both active=True for c1, idle for c2
        with patch.object(m, 'clients', [c1, c2]):
            m.apply_limits(dl, ul, "THROTTLE")

        # Reset call counts; now c2 becomes active
        c1.set_speed_limits.reset_mock()
        c2.set_speed_limits.reset_mock()
        c2.get_torrent_activity.return_value = (2, 2)  # c2 now active
        m.last_dl_limit = dl
        m.last_ul_limit = ul
        m.last_detail = "THROTTLE"

        with patch.object(m, 'clients', [c1, c2]):
            m.apply_limits(dl, ul, "THROTTLE")

        # Re-apply should have happened (both now 50/50)
        c1.set_speed_limits.assert_called_once()
        c2.set_speed_limits.assert_called_once()

    def test_unlimited_dl_stays_unlimited_for_active_instance(self):
        """0 DL budget (unlimited) should pass through as 0 for active instances."""
        ul = 50 * 1024 * 1024
        c1 = self._make_client(8080, dl_count=2, ul_count=1)
        c2 = self._make_client(8081, dl_count=0, ul_count=0)
        with patch.object(m, 'clients', [c1, c2]):
            m.apply_limits(0, ul, "THROTTLE")
        # c1 active: DL=0 (unlimited), UL=full budget
        c1.set_speed_limits.assert_called_once_with(0, ul)
        # c2 idle: DL=0 (unlimited, 0 passes through), UL=MIN
        c2.set_speed_limits.assert_called_once_with(0, m.MIN_QBT_UL_BYTES)


# ---------------------------------------------------------------------------
# get_plex_sessions
# ---------------------------------------------------------------------------

class TestTransmissionClient(unittest.TestCase):
    def _client(self):
        return m.TransmissionClient("host", 9091, "user", "pw")

    def test_login_handshake_with_409(self):
        import io
        from email.message import Message
        hdr = Message()
        hdr["X-Transmission-Session-Id"] = "SID-XYZ"
        err = HTTPError("u", 409, "conflict", hdr, io.BytesIO(b""))
        ok_resp = _json_response({"result": "success", "arguments": {}})
        with patch("qbt_flow.urlopen", side_effect=[err, ok_resp]):
            c = self._client()
            ok = c.login()
        self.assertTrue(ok)
        self.assertEqual(c.session_id, "SID-XYZ")

    def test_set_speed_limits_converts_to_kb(self):
        c = self._client()
        c.session_id = "s"
        with patch("qbt_flow.urlopen", return_value=_json_response({"result": "success"})) as u:
            ok = c.set_speed_limits(50 * 1024 * 1024, 25 * 1024 * 1024)
        self.assertTrue(ok)
        args = json.loads(u.call_args[0][0].data.decode())["arguments"]
        self.assertEqual(args["speed-limit-down"], 51200)   # 50 MB/s in KB/s
        self.assertEqual(args["speed-limit-up"], 25600)
        self.assertTrue(args["speed-limit-down-enabled"])
        self.assertTrue(args["speed-limit-up-enabled"])

    def test_set_speed_limits_zero_disables(self):
        c = self._client()
        c.session_id = "s"
        with patch("qbt_flow.urlopen", return_value=_json_response({"result": "success"})) as u:
            c.set_speed_limits(0, 0)
        args = json.loads(u.call_args[0][0].data.decode())["arguments"]
        self.assertFalse(args["speed-limit-down-enabled"])
        self.assertFalse(args["speed-limit-up-enabled"])
        self.assertNotIn("speed-limit-down", args)

    def test_is_alt_limits_active(self):
        c = self._client()
        c.session_id = "s"
        with patch("qbt_flow.urlopen", return_value=_json_response(
                {"result": "success", "arguments": {"alt-speed-enabled": True}})):
            self.assertTrue(c.is_alt_limits_active())
        with patch("qbt_flow.urlopen", return_value=_json_response(
                {"result": "success", "arguments": {"alt-speed-enabled": False}})):
            self.assertFalse(c.is_alt_limits_active())

    def test_get_torrent_activity_counts_by_status(self):
        c = self._client()
        c.session_id = "s"
        torrents = {"result": "success", "arguments": {"torrents": [
            {"status": 4, "rateDownload": 2_000_000, "rateUpload": 0},   # downloading
            {"status": 6, "rateDownload": 0, "rateUpload": 500_000},     # seeding
            {"status": 0, "rateDownload": 0, "rateUpload": 0},           # stopped
        ]}}
        with patch("qbt_flow.urlopen", return_value=_json_response(torrents)):
            self.assertEqual(c.get_torrent_activity(), (1, 1))

    def test_get_torrent_activity_none_on_failure(self):
        c = self._client()
        c.session_id = "s"
        with patch("qbt_flow.urlopen", side_effect=URLError("down")):
            self.assertIsNone(c.get_torrent_activity())

    def test_set_speed_limits_false_on_error(self):
        c = self._client()
        c.session_id = "s"
        with patch("qbt_flow.urlopen", side_effect=URLError("down")):
            self.assertFalse(c.set_speed_limits(1024, 1024))


class TestGetTautulliSessions(unittest.TestCase):
    def _activity(self, sessions):
        return _json_response({"response": {"result": "success", "data": {"sessions": sessions}}})

    def test_sums_bandwidth_and_counts(self):
        resp = self._activity([
            {"state": "playing", "bandwidth": "12000", "location": "wan"},
            {"state": "playing", "bandwidth": "8000", "location": "wan"},
        ])
        with patch("qbt_flow.urlopen", return_value=resp):
            count, bps = m.get_tautulli_sessions("http://taut", "key")
        self.assertEqual(count, 2)
        self.assertEqual(bps, 20_000_000)   # (12000+8000) kbps → bps

    def test_paused_excluded(self):
        resp = self._activity([{"state": "paused", "bandwidth": "5000", "location": "wan"}])
        with patch("qbt_flow.urlopen", return_value=resp):
            count, bps = m.get_tautulli_sessions("http://taut", "key")
        self.assertEqual((count, bps), (0, 0))

    def test_lan_excluded_when_enabled(self):
        resp = self._activity([
            {"state": "playing", "bandwidth": "12000", "location": "wan"},
            {"state": "playing", "bandwidth": "8000", "location": "lan"},
        ])
        m.IGNORE_LAN_STREAMS = True
        self.addCleanup(setattr, m, "IGNORE_LAN_STREAMS", False)
        with patch("qbt_flow.urlopen", return_value=resp):
            count, bps = m.get_tautulli_sessions("http://taut", "key")
        self.assertEqual(count, 1)
        self.assertEqual(bps, 12_000_000)

    def test_error_returns_minus_one(self):
        with patch("qbt_flow.urlopen", side_effect=URLError("timeout")):
            count, bps = m.get_tautulli_sessions("http://taut", "key")
        self.assertEqual(count, -1)


class TestClientIsLan(unittest.TestCase):
    def test_rfc1918_is_lan(self):
        for ip in ("192.168.1.5", "10.0.0.9", "172.16.4.4", "172.31.255.1"):
            self.assertTrue(m._client_is_lan(ip), ip)

    def test_loopback_and_link_local_are_lan(self):
        for ip in ("127.0.0.1", "169.254.1.1", "::1", "fe80::1", "fd12::9"):
            self.assertTrue(m._client_is_lan(ip), ip)

    def test_public_is_not_lan(self):
        # incl. CGNAT (100.64/10) and documentation (203.0.113/24) — both remote
        for ip in ("8.8.8.8", "1.1.1.1", "100.64.0.1", "203.0.113.7", "2606:4700::1111"):
            self.assertFalse(m._client_is_lan(ip), ip)

    def test_strips_port_suffix(self):
        self.assertTrue(m._client_is_lan("192.168.1.5:34521"))
        self.assertTrue(m._client_is_lan("[fe80::1]:8096"))
        self.assertFalse(m._client_is_lan("8.8.8.8:443"))

    def test_empty_or_garbage_is_not_lan(self):
        for v in ("", None, "garbage", "not-an-ip", "999.999.999.999"):
            self.assertFalse(m._client_is_lan(v), repr(v))


class TestGetPlexSessions(unittest.TestCase):
    def setUp(self):
        m.PLEX_URL   = "http://localhost:32400"
        m.PLEX_TOKEN = "test-token"

    def test_lan_stream_excluded_when_enabled(self):
        xml = b"""<MediaContainer>
          <Video title="lan" bitrate="8000"><Player state="playing" local="1" address="192.168.1.5"/></Video>
          <Video title="wan" bitrate="5000"><Player state="playing" local="0" address="9.9.9.9"/></Video>
        </MediaContainer>"""
        m.IGNORE_LAN_STREAMS = True
        self.addCleanup(setattr, m, "IGNORE_LAN_STREAMS", False)
        with patch("qbt_flow.urlopen", return_value=_make_response(xml)):
            count, bps = m.get_plex_sessions()
        self.assertEqual(count, 1)          # only the WAN stream
        self.assertEqual(bps, 5_000_000)

    def test_lan_stream_counted_when_disabled(self):
        xml = b"""<MediaContainer>
          <Video title="lan" bitrate="8000"><Player state="playing" local="1" address="192.168.1.5"/></Video>
          <Video title="wan" bitrate="5000"><Player state="playing" local="0" address="9.9.9.9"/></Video>
        </MediaContainer>"""
        m.IGNORE_LAN_STREAMS = False
        with patch("qbt_flow.urlopen", return_value=_make_response(xml)):
            count, bps = m.get_plex_sessions()
        self.assertEqual(count, 2)

    def test_no_sessions(self):
        xml = b'<?xml version="1.0"?><MediaContainer size="0"></MediaContainer>'
        with patch("qbt_flow.urlopen", return_value=_make_response(xml)):
            count, bps = m.get_plex_sessions()
        self.assertEqual(count, 0)
        self.assertEqual(bps, 0)

    def test_single_active_video_stream(self):
        xml = b"""<?xml version="1.0"?>
<MediaContainer size="1">
  <Video bitrate="20000" key="/library/metadata/1">
    <Player state="playing" />
  </Video>
</MediaContainer>"""
        with patch("qbt_flow.urlopen", return_value=_make_response(xml)):
            count, bps = m.get_plex_sessions()
        self.assertEqual(count, 1)
        self.assertEqual(bps, 20_000_000)   # 20000 kbps × 1000

    def test_paused_session_excluded(self):
        xml = b"""<?xml version="1.0"?>
<MediaContainer size="1">
  <Video bitrate="20000" key="/library/metadata/1">
    <Player state="paused" />
  </Video>
</MediaContainer>"""
        with patch("qbt_flow.urlopen", return_value=_make_response(xml)):
            count, bps = m.get_plex_sessions()
        self.assertEqual(count, 0)
        self.assertEqual(bps, 0)

    def test_stopped_session_excluded(self):
        xml = b"""<?xml version="1.0"?>
<MediaContainer size="1">
  <Video bitrate="20000" key="/library/metadata/1">
    <Player state="stopped" />
  </Video>
</MediaContainer>"""
        with patch("qbt_flow.urlopen", return_value=_make_response(xml)):
            count, bps = m.get_plex_sessions()
        self.assertEqual(count, 0)
        self.assertEqual(bps, 0)

    def test_multiple_streams_bitrate_summed(self):
        xml = b"""<?xml version="1.0"?>
<MediaContainer size="2">
  <Video bitrate="10000" key="/library/metadata/1">
    <Player state="playing" />
  </Video>
  <Video bitrate="15000" key="/library/metadata/2">
    <Player state="playing" />
  </Video>
</MediaContainer>"""
        with patch("qbt_flow.urlopen", return_value=_make_response(xml)):
            count, bps = m.get_plex_sessions()
        self.assertEqual(count, 2)
        self.assertEqual(bps, 25_000_000)

    def test_audio_track_session_counted(self):
        xml = b"""<?xml version="1.0"?>
<MediaContainer size="1">
  <Track bitrate="320" key="/library/metadata/music/1">
    <Player state="playing" />
  </Track>
</MediaContainer>"""
        with patch("qbt_flow.urlopen", return_value=_make_response(xml)):
            count, bps = m.get_plex_sessions()
        self.assertEqual(count, 1)
        self.assertEqual(bps, 320_000)

    def test_bitrate_fallback_to_media_element(self):
        xml = b"""<?xml version="1.0"?>
<MediaContainer size="1">
  <Video key="/library/metadata/1">
    <Player state="playing" />
    <Media bitrate="8000" />
  </Video>
</MediaContainer>"""
        with patch("qbt_flow.urlopen", return_value=_make_response(xml)):
            count, bps = m.get_plex_sessions()
        self.assertEqual(count, 1)
        self.assertEqual(bps, 8_000_000)

    def test_mixed_active_and_paused(self):
        xml = b"""<?xml version="1.0"?>
<MediaContainer size="2">
  <Video bitrate="10000" key="/library/metadata/1">
    <Player state="playing" />
  </Video>
  <Video bitrate="10000" key="/library/metadata/2">
    <Player state="paused" />
  </Video>
</MediaContainer>"""
        with patch("qbt_flow.urlopen", return_value=_make_response(xml)):
            count, bps = m.get_plex_sessions()
        self.assertEqual(count, 1)
        self.assertEqual(bps, 10_000_000)

    def test_urlerror_returns_minus_one(self):
        with patch("qbt_flow.urlopen", side_effect=URLError("timeout")):
            count, bps = m.get_plex_sessions()
        self.assertEqual(count, -1)
        self.assertEqual(bps, 0)

    def test_httperror_returns_minus_one(self):
        with patch("qbt_flow.urlopen", side_effect=HTTPError("", 401, "Unauthorized", Message(), None)):
            count, bps = m.get_plex_sessions()
        self.assertEqual(count, -1)
        self.assertEqual(bps, 0)

    def test_malformed_xml_returns_minus_one(self):
        with patch("qbt_flow.urlopen", return_value=_make_response(b"not xml at all <>")):
            count, bps = m.get_plex_sessions()
        self.assertEqual(count, -1)
        self.assertEqual(bps, 0)


# ---------------------------------------------------------------------------
# _validate_config
# ---------------------------------------------------------------------------

class TestValidateConfig(unittest.TestCase):
    def setUp(self):
        self._orig_servers = m._configured_servers[:]
        self._orig_inst  = m.QBT_INSTANCES

    def tearDown(self):
        m._configured_servers[:] = self._orig_servers
        m.QBT_INSTANCES = self._orig_inst

    def test_no_servers_exits(self):
        m._configured_servers[:] = []
        with self.assertRaises(SystemExit):
            m._validate_config()

    def test_empty_instances_exits(self):
        m.QBT_INSTANCES = []
        with self.assertRaises(SystemExit):
            m._validate_config()

    def test_valid_config_passes(self):
        m._configured_servers[:] = [("plex", "url", "tok", m.get_plex_sessions)]
        m.QBT_INSTANCES = [("host", 8080, "u", "p", "http")]
        m._validate_config()   # must not raise


# ---------------------------------------------------------------------------
# Signal / stop_event
# ---------------------------------------------------------------------------

class TestStopEvent(unittest.TestCase):
    def setUp(self):
        m.stop_event.clear()

    def tearDown(self):
        m.stop_event.clear()

    def test_stop_event_is_threading_event(self):
        self.assertIsInstance(m.stop_event, threading.Event)

    def test_signal_handler_sets_stop_event(self):
        self.assertFalse(m.stop_event.is_set())
        m.handle_signal(15, None)
        self.assertTrue(m.stop_event.is_set())

    def test_stop_event_initially_clear(self):
        self.assertFalse(m.stop_event.is_set())


# ---------------------------------------------------------------------------
# Config env helpers
# ---------------------------------------------------------------------------

class TestEnvHelpers(unittest.TestCase):
    def test_env_returns_value(self):
        with patch.dict(os.environ, {"_TEST_KEY": "hello"}):
            self.assertEqual(m._env("_TEST_KEY"), "hello")

    def test_env_returns_default(self):
        os.environ.pop("_TEST_MISSING", None)
        self.assertEqual(m._env("_TEST_MISSING", "default"), "default")

    def test_env_int_parses(self):
        with patch.dict(os.environ, {"_TEST_INT": "42"}):
            self.assertEqual(m._env_int("_TEST_INT", 0), 42)

    def test_env_int_returns_default_on_bad_value(self):
        with patch.dict(os.environ, {"_TEST_INT": "notanumber"}):
            self.assertEqual(m._env_int("_TEST_INT", 99), 99)

    def test_env_float_parses(self):
        with patch.dict(os.environ, {"_TEST_FLOAT": "1.5"}):
            self.assertAlmostEqual(m._env_float("_TEST_FLOAT", 0.0), 1.5)

    def test_env_float_returns_default_on_bad_value(self):
        with patch.dict(os.environ, {"_TEST_FLOAT": "abc"}):
            self.assertAlmostEqual(m._env_float("_TEST_FLOAT", 3.14), 3.14)

    def test_env_int_returns_default_when_missing(self):
        os.environ.pop("_TEST_MISSING_INT", None)
        self.assertEqual(m._env_int("_TEST_MISSING_INT", 7), 7)

    def test_env_float_returns_default_when_missing(self):
        os.environ.pop("_TEST_MISSING_FLOAT", None)
        self.assertAlmostEqual(m._env_float("_TEST_MISSING_FLOAT", 2.5), 2.5)


# ---------------------------------------------------------------------------
# Racing window — _is_racing_window
# ---------------------------------------------------------------------------

class TestIsRacingWindow(unittest.TestCase):
    def setUp(self):
        self._orig_enabled = m.RACING_WINDOW_ENABLED
        self._orig_start   = m.RACING_WINDOW_START
        self._orig_end     = m.RACING_WINDOW_END

    def tearDown(self):
        m.RACING_WINDOW_ENABLED = self._orig_enabled
        m.RACING_WINDOW_START   = self._orig_start
        m.RACING_WINDOW_END     = self._orig_end

    def test_disabled_always_false(self):
        m.RACING_WINDOW_ENABLED = False
        self.assertFalse(m._is_racing_window())

    def test_inside_normal_window(self):
        m.RACING_WINDOW_ENABLED = True
        m.RACING_WINDOW_START = 0
        m.RACING_WINDOW_END   = 7
        with patch("qbt_flow.datetime") as mock_dt:
            mock_dt.now.return_value.hour = 3
            self.assertTrue(m._is_racing_window())

    def test_outside_normal_window(self):
        m.RACING_WINDOW_ENABLED = True
        m.RACING_WINDOW_START = 0
        m.RACING_WINDOW_END   = 7
        with patch("qbt_flow.datetime") as mock_dt:
            mock_dt.now.return_value.hour = 12
            self.assertFalse(m._is_racing_window())

    def test_at_start_boundary(self):
        m.RACING_WINDOW_ENABLED = True
        m.RACING_WINDOW_START = 0
        m.RACING_WINDOW_END   = 7
        with patch("qbt_flow.datetime") as mock_dt:
            mock_dt.now.return_value.hour = 0
            self.assertTrue(m._is_racing_window())

    def test_at_end_boundary_excluded(self):
        m.RACING_WINDOW_ENABLED = True
        m.RACING_WINDOW_START = 0
        m.RACING_WINDOW_END   = 7
        with patch("qbt_flow.datetime") as mock_dt:
            mock_dt.now.return_value.hour = 7
            self.assertFalse(m._is_racing_window())

    def test_wrap_midnight_inside_late(self):
        """22:00–07:00 window, hour=23 → inside."""
        m.RACING_WINDOW_ENABLED = True
        m.RACING_WINDOW_START = 22
        m.RACING_WINDOW_END   = 7
        with patch("qbt_flow.datetime") as mock_dt:
            mock_dt.now.return_value.hour = 23
            self.assertTrue(m._is_racing_window())

    def test_wrap_midnight_inside_early(self):
        """22:00–07:00 window, hour=3 → inside."""
        m.RACING_WINDOW_ENABLED = True
        m.RACING_WINDOW_START = 22
        m.RACING_WINDOW_END   = 7
        with patch("qbt_flow.datetime") as mock_dt:
            mock_dt.now.return_value.hour = 3
            self.assertTrue(m._is_racing_window())

    def test_wrap_midnight_outside(self):
        """22:00–07:00 window, hour=15 → outside."""
        m.RACING_WINDOW_ENABLED = True
        m.RACING_WINDOW_START = 22
        m.RACING_WINDOW_END   = 7
        with patch("qbt_flow.datetime") as mock_dt:
            mock_dt.now.return_value.hour = 15
            self.assertFalse(m._is_racing_window())


# ---------------------------------------------------------------------------
# Racing window — apply_limits integration
# ---------------------------------------------------------------------------

class TestApplyLimitsRacing(unittest.TestCase):
    def setUp(self):
        m.last_dl_limit = None
        m.last_ul_limit = None
        m.last_racing_active = None
        m.DRY_RUN = False
        m.RACING_WINDOW_ENABLED = True
        m.RACING_INSTANCE_PORT  = 39001
        m.RACING_NON_RACING_DL_LIMIT = 5 * 1024 * 1024
        m.RACING_NON_RACING_UL_LIMIT = 5 * 1024 * 1024
        m.MIN_QBT_DL_BYTES = 10 * 1024 * 1024
        m.MIN_QBT_UL_BYTES =  5 * 1024 * 1024
        self._orig_dynamic_split = m.QBT_DYNAMIC_SPLIT
        self._orig_split = m.QBT_SPLIT_BETWEEN_INSTANCES
        m.QBT_DYNAMIC_SPLIT = False
        m.QBT_SPLIT_BETWEEN_INSTANCES = False

    def tearDown(self):
        m.last_dl_limit = None
        m.last_ul_limit = None
        m.last_racing_active = None
        m.DRY_RUN = False
        m.RACING_WINDOW_ENABLED = False
        m.QBT_DYNAMIC_SPLIT = self._orig_dynamic_split
        m.QBT_SPLIT_BETWEEN_INSTANCES = self._orig_split

    def _make_client(self, port, success=True):
        client = MagicMock()
        client.ensure_logged_in.return_value = True
        client.set_speed_limits.return_value = success
        client.base = f"http://localhost:{port}"
        client.cookie = "SID=test"
        return client

    @patch("qbt_flow._is_racing_window", return_value=True)
    def test_racing_caps_media_instance(self, _mock):
        media  = self._make_client(39000)
        racing = self._make_client(39001)
        dl = 100 * 1024 * 1024
        ul = 50 * 1024 * 1024
        with patch.object(m, 'clients', [media, racing]):
            m.apply_limits(dl, ul, "THROTTLE")
        # Media instance (39000) should be capped
        media.set_speed_limits.assert_called_once_with(
            m.RACING_NON_RACING_DL_LIMIT,
            m.RACING_NON_RACING_UL_LIMIT,
        )
        # Racing instance (39001) should get remainder
        expected_dl = max(dl - m.RACING_NON_RACING_DL_LIMIT, m.MIN_QBT_DL_BYTES)
        expected_ul = max(ul - m.RACING_NON_RACING_UL_LIMIT, m.MIN_QBT_UL_BYTES)
        racing.set_speed_limits.assert_called_once_with(expected_dl, expected_ul)

    @patch("qbt_flow._is_racing_window", return_value=True)
    def test_racing_unlimited_gives_both_unlimited(self, _mock):
        """When no streams (dl=0, ul=0 NORMAL), racing instance gets unlimited."""
        media  = self._make_client(39000)
        racing = self._make_client(39001)
        with patch.object(m, 'clients', [media, racing]):
            m.apply_limits(0, 0, "NORMAL")
        # Racing instance gets 0, 0 (both unlimited — no streams)
        racing.set_speed_limits.assert_called_once_with(0, 0)
        # Media still capped
        media.set_speed_limits.assert_called_once_with(
            m.RACING_NON_RACING_DL_LIMIT,
            m.RACING_NON_RACING_UL_LIMIT,
        )

    @patch("qbt_flow._is_racing_window", return_value=True)
    def test_racing_unlimited_dl_still_throttles_ul(self, _mock):
        """When DL is unlimited (0) but UL has a budget (streams active),
        the racing instance should get throttled UL, not unlimited."""
        media  = self._make_client(39000)
        racing = self._make_client(39001)
        ul = 50 * 1024 * 1024
        with patch.object(m, 'clients', [media, racing]):
            m.apply_limits(0, ul, "THROTTLE")
        # Racing instance: DL unlimited, UL = ul - cap
        expected_ul = max(ul - m.RACING_NON_RACING_UL_LIMIT, m.MIN_QBT_UL_BYTES)
        racing.set_speed_limits.assert_called_once_with(0, expected_ul)
        # Media instance: still hard-capped on both
        media.set_speed_limits.assert_called_once_with(
            m.RACING_NON_RACING_DL_LIMIT,
            m.RACING_NON_RACING_UL_LIMIT,
        )

    @patch("qbt_flow._is_racing_window", return_value=True)
    def test_racing_enforces_min_floor_on_racing_instance(self, _mock):
        """If total minus cap < MIN floor, racing instance gets MIN."""
        media  = self._make_client(39000)
        racing = self._make_client(39001)
        # dl barely above the non-racing cap → racing gets MIN
        dl = m.RACING_NON_RACING_DL_LIMIT + 1
        ul = m.RACING_NON_RACING_UL_LIMIT + 1
        with patch.object(m, 'clients', [media, racing]):
            m.apply_limits(dl, ul, "THROTTLE")
        racing.set_speed_limits.assert_called_once_with(
            m.MIN_QBT_DL_BYTES,
            m.MIN_QBT_UL_BYTES,
        )

    @patch("qbt_flow._is_racing_window", return_value=True)
    def test_racing_dry_run_logs_labels(self, _mock):
        m.DRY_RUN = True
        media  = self._make_client(39000)
        racing = self._make_client(39001)
        with patch.object(m, 'clients', [media, racing]):
            # Should not raise; should not call set_speed_limits
            m.apply_limits(100 * 1024 * 1024, 50 * 1024 * 1024, "THROTTLE")
        media.set_speed_limits.assert_not_called()
        racing.set_speed_limits.assert_not_called()

    @patch("qbt_flow._is_racing_window", return_value=True)
    def test_racing_always_reapplies_even_if_unchanged(self, _mock):
        """During racing window, tolerance skip is disabled."""
        client = self._make_client(39001)
        m.last_dl_limit = 50 * 1024 * 1024
        m.last_ul_limit = 25 * 1024 * 1024
        with patch.object(m, 'clients', [client]):
            m.apply_limits(50 * 1024 * 1024, 25 * 1024 * 1024, "THROTTLE")
        # Single instance → no racing split (needs >1), but tolerance IS skipped
        client.set_speed_limits.assert_called_once()

    @patch("qbt_flow._is_racing_window", return_value=True)
    def test_racing_single_instance_no_racing_split(self, _mock):
        """With a single instance, racing window doesn't do special split."""
        client = self._make_client(39001)
        dl = 100 * 1024 * 1024
        ul = 50 * 1024 * 1024
        with patch.object(m, 'clients', [client]):
            m.apply_limits(dl, ul, "THROTTLE")
        # Single instance → normal path (no split, no racing logic)
        client.set_speed_limits.assert_called_once_with(dl, ul)

    def test_racing_to_normal_transition_reapplies(self):
        """When racing ends but limits are unchanged, must still re-apply to uncap media."""
        media  = self._make_client(39000)
        racing = self._make_client(39001)

        # First call: racing active, dl=0 (no Plex streams)
        with patch("qbt_flow._is_racing_window", return_value=True), \
             patch.object(m, 'clients', [media, racing]):
            m.apply_limits(0, 0, "NORMAL")
        # Media was capped during racing
        media.set_speed_limits.assert_called_once_with(
            m.RACING_NON_RACING_DL_LIMIT,
            m.RACING_NON_RACING_UL_LIMIT,
        )
        media.reset_mock()
        racing.reset_mock()

        # Second call: racing ended, same dl=0 ul=0 — must NOT skip
        with patch("qbt_flow._is_racing_window", return_value=False), \
             patch.object(m, 'clients', [media, racing]):
            m.apply_limits(0, 0, "NORMAL")
        # Both should now be unlimited (0, 0)
        media.set_speed_limits.assert_called_once_with(0, 0)
        racing.set_speed_limits.assert_called_once_with(0, 0)


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

class TestMain(unittest.TestCase):
    def setUp(self):
        self._orig_token = m.PLEX_TOKEN
        self._orig_inst  = m.QBT_INSTANCES
        self._orig_dry   = m.DRY_RUN

    def tearDown(self):
        m.PLEX_TOKEN    = self._orig_token
        m.QBT_INSTANCES = self._orig_inst
        m.DRY_RUN       = self._orig_dry
        m.stop_event.clear()
        m.wake_event.clear()

    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions", return_value=(0, 0))
    def test_main_loop_normal_no_streams(self, mock_plex, mock_apply):
        """One iteration: no streams → NORMAL limits."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]

        # Stop after one iteration
        def stop_after_first(*args, **kwargs):
            m.stop_event.set()

        mock_apply.side_effect = stop_after_first

        with patch("sys.argv", ["prog", "--dry-run"]):
            m.main()
        mock_apply.assert_called()

    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions", return_value=(2, 50_000_000))
    def test_main_loop_throttle_with_streams(self, mock_plex, mock_apply):
        """One iteration: active streams → THROTTLE limits."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]

        call_count = [0]
        def stop_on_second_call(*args, **kwargs):
            call_count[0] += 1
            if call_count[0] >= 1:
                m.stop_event.set()

        mock_apply.side_effect = stop_on_second_call

        with patch("sys.argv", ["prog", "--dry-run"]):
            m.main()

        # First apply was THROTTLE (with detail), second was SHUTDOWN cleanup
        calls = mock_apply.call_args_list
        self.assertTrue(any("THROTTLE" in str(c) for c in calls))

    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions", return_value=(-1, 0))
    def test_main_loop_plex_unreachable_keep(self, mock_plex, mock_apply):
        """Plex unreachable with keep action → no apply_limits call in loop."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.UNREACHABLE_ACTION = "keep"

        # Run one iteration then stop. The loop waits on wake_event, so hook
        # that (unreachable+keep performs no apply_limits we could hook instead).
        original_wait = m.wake_event.wait
        call_count = [0]
        def wait_and_stop(timeout):
            call_count[0] += 1
            if call_count[0] >= 1:
                m.stop_event.set()
            return original_wait(0)

        with patch.object(m.wake_event, "wait", side_effect=wait_and_stop), \
             patch("sys.argv", ["prog", "--dry-run"]):
            m.main()

    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions", return_value=(-1, 0))
    def test_main_loop_plex_unreachable_unlimited(self, mock_plex, mock_apply):
        """Plex unreachable with unlimited action → apply unlimited."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.UNREACHABLE_ACTION = "unlimited"

        def stop_after_first(*args, **kwargs):
            m.stop_event.set()

        mock_apply.side_effect = stop_after_first

        with patch("sys.argv", ["prog", "--dry-run"]):
            m.main()
        mock_apply.assert_called()

    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions", return_value=(0, 0))
    def test_main_non_dry_run_cleanup(self, mock_plex, mock_apply):
        """Non-dry-run shutdown calls apply_limits(0, 0, SHUTDOWN, force=True)."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.stop_event.set()  # stop immediately

        with patch("sys.argv", ["prog"]):
            m.main()
        # Should have called apply_limits for SHUTDOWN with force=True
        calls = mock_apply.call_args_list
        shutdown_calls = [c for c in calls if "SHUTDOWN" in str(c)]
        self.assertTrue(len(shutdown_calls) > 0)

    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions", return_value=(0, 0))
    def test_main_racing_window_log(self, mock_plex, mock_apply):
        """Main logs racing window config when enabled."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.RACING_WINDOW_ENABLED = True
        m.RACING_WINDOW_START   = 0
        m.RACING_WINDOW_END     = 7
        m.stop_event.set()

        with patch("sys.argv", ["prog", "--dry-run"]):
            m.main()
        m.RACING_WINDOW_ENABLED = False


# ---------------------------------------------------------------------------
# load_env
# ---------------------------------------------------------------------------

class TestConfigWarningStartup(unittest.TestCase):
    """Regression: an unparseable QBT_ACTIVE_*_THRESHOLD used to crash at import
    time with `NameError: name 'log' is not defined`, because the warning was
    emitted before the logger was constructed."""

    def _import_with(self, env_extra):
        env = dict(os.environ)
        env["QBT_INSTANCES"] = "localhost:8080:admin:pass"
        env["LOG_FILE"] = os.devnull
        env.update(env_extra)
        return subprocess.run(
            [sys.executable, "-c", "import qbt_flow"],
            cwd=str(Path(m.__file__).parent),
            env=env, capture_output=True, text=True,
        )

    def test_unparseable_threshold_does_not_crash(self):
        result = self._import_with({"QBT_ACTIVE_DL_THRESHOLD": "banana"})
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertNotIn("NameError", result.stderr)
        # The warning must still be surfaced.
        self.assertIn("could not be parsed", result.stderr + result.stdout)

    def test_unparseable_speed_settings_all_warn(self):
        for key in ("TOTAL_BANDWIDTH", "TOTAL_UPLOAD", "MIN_QBT_DL", "MAX_QBT_UL",
                    "RACING_NON_RACING_UL_LIMIT"):
            with self.subTest(key=key):
                result = self._import_with({key: "5 apples"})
                self.assertEqual(result.returncode, 0, msg=result.stderr)
                self.assertIn("%s='5 apples' could not be parsed" % key,
                              result.stderr + result.stdout)

    def test_zero_and_negative_do_not_warn(self):
        for value in ("0", "0MB/s", "-1", ""):
            with self.subTest(value=value):
                result = self._import_with({"MAX_QBT_UL": value})
                self.assertEqual(result.returncode, 0, msg=result.stderr)
                self.assertNotIn("could not be parsed", result.stderr + result.stdout)

    def test_valid_threshold_imports_cleanly(self):
        result = self._import_with({"QBT_ACTIVE_DL_THRESHOLD": "500KB"})
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertNotIn("could not be parsed", result.stderr + result.stdout)


class TestLoadEnv(unittest.TestCase):
    def _load(self, line):
        """Load one 'KEY=value' line and return the resulting value."""
        from unittest.mock import mock_open
        with patch.dict("os.environ"), \
             patch("pathlib.Path.exists", return_value=True), \
             patch("builtins.open", mock_open(read_data=line + "\n")):
            key = line.split("=", 1)[0]
            os.environ.pop(key, None)
            m._load_env()
            return os.environ[key]

    def test_inline_comments_are_stripped(self):
        self.assertEqual(self._load("TOTAL_UPLOAD=50Mbps       # 50 Mbps up"), "50Mbps")
        self.assertEqual(self._load("TOTAL_UPLOAD=50Mbps\t#up"), "50Mbps")
        self.assertEqual(self._load("LOG_FILE= # stdout only"), "")

    def test_hash_inside_value_is_kept(self):
        self.assertEqual(self._load("QBT_INSTANCES=h:1:u:pa#ss#"), "h:1:u:pa#ss#")
        self.assertEqual(self._load("PLEX_TOKEN=#abc"), "#abc")

    def test_documented_env_examples_parse_when_copied_verbatim(self):
        root = Path(m.__file__).parent
        text = (root / "README.md").read_text(encoding="utf-8")
        text += (root / "config.env.example").read_text(encoding="utf-8")
        checked = 0
        for line in text.splitlines():
            line = line.lstrip("#").strip()
            name = line.split("=", 1)[0]
            if name.startswith(("TOTAL_", "MIN_QBT_", "MAX_QBT_", "RACING_NON_RACING_")) \
                    and name.isupper() and "=" in line:
                with self.subTest(line=line):
                    self.assertGreater(m._parse_speed(self._load(line)), 0)
                    checked += 1
        self.assertGreaterEqual(checked, 10)

    def test_load_env_skips_comments_and_blanks(self):
        from unittest.mock import mock_open
        fake_content = "# comment\n\nFOO_TEST_VAR=hello\nexport BAR_TEST_VAR=world\n"
        with patch("pathlib.Path.exists", return_value=True), \
             patch("builtins.open", mock_open(read_data=fake_content)):
            # Clear to ensure setdefault can write
            os.environ.pop("FOO_TEST_VAR", None)
            os.environ.pop("BAR_TEST_VAR", None)
            m._load_env()
        self.assertEqual(os.environ.get("FOO_TEST_VAR"), "hello")
        self.assertEqual(os.environ.get("BAR_TEST_VAR"), "world")
        # Cleanup
        os.environ.pop("FOO_TEST_VAR", None)
        os.environ.pop("BAR_TEST_VAR", None)

    def test_load_env_does_not_overwrite_existing(self):
        from unittest.mock import mock_open
        os.environ["EXISTING_VAR"] = "original"
        fake_content = "EXISTING_VAR=overwritten\n"
        with patch("pathlib.Path.exists", return_value=True), \
             patch("builtins.open", mock_open(read_data=fake_content)):
            m._load_env()
        self.assertEqual(os.environ["EXISTING_VAR"], "original")
        os.environ.pop("EXISTING_VAR", None)

    def test_load_env_no_file(self):
        with patch("pathlib.Path.exists", return_value=False):
            m._load_env()  # should not raise


# ---------------------------------------------------------------------------
# BackoffTracker
# ---------------------------------------------------------------------------

class TestBackoffTracker(unittest.TestCase):
    def test_no_failures_skip_returns_false(self):
        bt = m.BackoffTracker()
        self.assertFalse(bt.should_skip())

    def test_record_failure_increases_delay(self):
        bt = m.BackoffTracker(max_interval=300)
        d1 = bt.record_failure()
        d2 = bt.record_failure()
        self.assertEqual(d1, 2)
        self.assertEqual(d2, 4)

    def test_record_success_resets(self):
        bt = m.BackoffTracker()
        bt.record_failure()
        bt.record_failure()
        bt.record_success()
        self.assertEqual(bt.failures, 0)
        self.assertFalse(bt.should_skip())

    def test_max_interval_cap(self):
        bt = m.BackoffTracker(max_interval=10)
        for _ in range(20):
            bt.record_failure()
        self.assertEqual(bt.current_delay(), 10)

    def test_should_skip_during_backoff(self):
        bt = m.BackoffTracker()
        bt.record_failure()
        # Just recorded a failure — should skip because _next_retry is in the future
        self.assertTrue(bt.should_skip())

    def test_current_delay_zero_when_no_failures(self):
        bt = m.BackoffTracker()
        self.assertEqual(bt.current_delay(), 0)


# ---------------------------------------------------------------------------
# Jellyfin / Emby sessions
# ---------------------------------------------------------------------------

class TestJellyfinEmbySessions(unittest.TestCase):
    def setUp(self):
        # These fetchers read the module-level URL/token globals, which are
        # empty unless a config.env is present. Set them explicitly so the
        # tests build a valid absolute request URL in any environment.
        self._saved = (m.JELLYFIN_URL, m.JELLYFIN_TOKEN, m.EMBY_URL, m.EMBY_TOKEN)
        m.JELLYFIN_URL = "http://jellyfin.local:8096"
        m.JELLYFIN_TOKEN = "test-token"
        m.EMBY_URL = "http://emby.local:8096"
        m.EMBY_TOKEN = "test-token"

    def tearDown(self):
        m.JELLYFIN_URL, m.JELLYFIN_TOKEN, m.EMBY_URL, m.EMBY_TOKEN = self._saved

    def test_lan_session_excluded_when_enabled(self):
        data = json.dumps([
            {"NowPlayingItem": {"Name": "lan", "Bitrate": 10_000_000},
             "PlayState": {"IsPaused": False}, "RemoteEndPoint": "192.168.1.9"},
            {"NowPlayingItem": {"Name": "wan", "Bitrate": 20_000_000},
             "PlayState": {"IsPaused": False}, "RemoteEndPoint": "1.2.3.4:55123"},
        ]).encode()
        m.IGNORE_LAN_STREAMS = True
        self.addCleanup(setattr, m, "IGNORE_LAN_STREAMS", False)
        with patch("qbt_flow.urlopen", return_value=_make_response(data)):
            count, bps = m.get_jellyfin_sessions()
        self.assertEqual(count, 1)          # only the WAN stream
        self.assertEqual(bps, 20_000_000)

    def test_lan_session_counted_when_disabled(self):
        data = json.dumps([
            {"NowPlayingItem": {"Name": "lan", "Bitrate": 10_000_000},
             "PlayState": {"IsPaused": False}, "RemoteEndPoint": "192.168.1.9"},
            {"NowPlayingItem": {"Name": "wan", "Bitrate": 20_000_000},
             "PlayState": {"IsPaused": False}, "RemoteEndPoint": "1.2.3.4:55123"},
        ]).encode()
        m.IGNORE_LAN_STREAMS = False
        with patch("qbt_flow.urlopen", return_value=_make_response(data)):
            count, bps = m.get_jellyfin_sessions()
        self.assertEqual(count, 2)

    def test_jellyfin_uses_mediabrowser_authorization_header(self):
        # Jellyfin 12 rejects the legacy X-Emby-Token header with 401.
        with patch("qbt_flow.urlopen", return_value=_make_response(b"[]")) as mock_open:
            m.get_jellyfin_sessions()
        req = mock_open.call_args[0][0]
        self.assertEqual(req.get_header("Authorization"), 'MediaBrowser Token="test-token"')
        self.assertIsNone(req.get_header("X-emby-token"))

    def test_emby_keeps_x_emby_token_header(self):
        with patch("qbt_flow.urlopen", return_value=_make_response(b"[]")) as mock_open:
            m.get_emby_sessions()
        req = mock_open.call_args[0][0]
        self.assertEqual(req.get_header("X-emby-token"), "test-token")
        self.assertIsNone(req.get_header("Authorization"))

    def test_jellyfin_active_session(self):
        data = json.dumps([
            {
                "NowPlayingItem": {"Bitrate": 20_000_000},
                "PlayState": {"IsPaused": False},
            }
        ]).encode()
        resp = _make_response(data)
        with patch("qbt_flow.urlopen", return_value=resp):
            count, bps = m.get_jellyfin_sessions()
        self.assertEqual(count, 1)
        self.assertEqual(bps, 20_000_000)

    def test_jellyfin_paused_excluded(self):
        data = json.dumps([
            {
                "NowPlayingItem": {"Bitrate": 20_000_000},
                "PlayState": {"IsPaused": True},
            }
        ]).encode()
        resp = _make_response(data)
        with patch("qbt_flow.urlopen", return_value=resp):
            count, bps = m.get_jellyfin_sessions()
        self.assertEqual(count, 0)
        self.assertEqual(bps, 0)

    def test_jellyfin_no_nowplayingitem_skipped(self):
        data = json.dumps([{"Id": "abc"}]).encode()
        resp = _make_response(data)
        with patch("qbt_flow.urlopen", return_value=resp):
            count, bps = m.get_jellyfin_sessions()
        self.assertEqual(count, 0)

    def test_jellyfin_error_returns_minus_one(self):
        with patch("qbt_flow.urlopen", side_effect=URLError("timeout")):
            count, bps = m.get_jellyfin_sessions()
        self.assertEqual(count, -1)

    def test_emby_uses_emby_path_prefix(self):
        data = json.dumps([
            {
                "NowPlayingItem": {"Bitrate": 8_000_000},
                "PlayState": {"IsPaused": False},
            }
        ]).encode()
        resp = _make_response(data)
        with patch("qbt_flow.urlopen", return_value=resp) as mock_url:
            count, bps = m.get_emby_sessions()
        self.assertEqual(count, 1)
        self.assertEqual(bps, 8_000_000)
        # Verify the URL contains /emby/Sessions
        call_args = mock_url.call_args
        req = call_args[0][0]
        self.assertIn("/emby/Sessions", req.full_url)

    def test_jellyfin_multiple_streams_summed(self):
        data = json.dumps([
            {"NowPlayingItem": {"Bitrate": 10_000_000}, "PlayState": {"IsPaused": False}},
            {"NowPlayingItem": {"Bitrate": 15_000_000}, "PlayState": {"IsPaused": False}},
        ]).encode()
        resp = _make_response(data)
        with patch("qbt_flow.urlopen", return_value=resp):
            count, bps = m.get_jellyfin_sessions()
        self.assertEqual(count, 2)
        self.assertEqual(bps, 25_000_000)

    def test_jellyfin_missing_bitrate_defaults_to_zero(self):
        data = json.dumps([
            {"NowPlayingItem": {"Name": "Some Movie"}, "PlayState": {"IsPaused": False}},
        ]).encode()
        resp = _make_response(data)
        with patch("qbt_flow.urlopen", return_value=resp):
            count, bps = m.get_jellyfin_sessions()
        self.assertEqual(count, 1)
        self.assertEqual(bps, 0)

    def test_jellyfin_transcoding_info_bitrate_fallback(self):
        """When NowPlayingItem has no Bitrate, use TranscodingInfo.Bitrate."""
        data = json.dumps([
            {
                "NowPlayingItem": {"Name": "Some Movie"},
                "PlayState": {"IsPaused": False},
                "TranscodingInfo": {"Bitrate": 9_872_000},
            }
        ]).encode()
        resp = _make_response(data)
        with patch("qbt_flow.urlopen", return_value=resp):
            count, bps = m.get_jellyfin_sessions()
        self.assertEqual(count, 1)
        self.assertEqual(bps, 9_872_000)

    def test_jellyfin_media_sources_bitrate_fallback(self):
        """When NowPlayingItem and TranscodingInfo have no Bitrate, use MediaSources."""
        data = json.dumps([
            {
                "NowPlayingItem": {
                    "Name": "Some Movie",
                    "MediaSources": [{"Bitrate": 15_000_000}],
                },
                "PlayState": {"IsPaused": False},
            }
        ]).encode()
        resp = _make_response(data)
        with patch("qbt_flow.urlopen", return_value=resp):
            count, bps = m.get_jellyfin_sessions()
        self.assertEqual(count, 1)
        self.assertEqual(bps, 15_000_000)

    def test_jellyfin_malformed_json_returns_minus_one(self):
        resp = _make_response(b"not json")
        with patch("qbt_flow.urlopen", return_value=resp):
            count, bps = m.get_jellyfin_sessions()
        self.assertEqual(count, -1)


# ---------------------------------------------------------------------------
# get_sessions dispatcher
# ---------------------------------------------------------------------------

class TestGetSessions(unittest.TestCase):
    def setUp(self):
        self._orig_servers = m._configured_servers[:]
        self._orig_backoffs = dict(m._server_backoffs)
        m._server_backoffs.clear()

    def tearDown(self):
        m._configured_servers[:] = self._orig_servers
        m._server_backoffs.clear()
        m._server_backoffs.update(self._orig_backoffs)

    def test_single_server(self):
        mock_fn = MagicMock(return_value=(2, 50_000_000))
        m._configured_servers[:] = [("plex", "url", "tok", mock_fn)]
        count, bps = m.get_sessions()
        self.assertEqual(count, 2)
        self.assertEqual(bps, 50_000_000)
        mock_fn.assert_called_once_with("url", "tok")

    def test_multiple_servers_aggregated(self):
        plex_fn = MagicMock(return_value=(1, 20_000_000))
        jf_fn = MagicMock(return_value=(2, 30_000_000))
        m._configured_servers[:] = [("plex", "u1", "t1", plex_fn), ("jellyfin", "u2", "t2", jf_fn)]
        count, bps = m.get_sessions()
        self.assertEqual(count, 3)
        self.assertEqual(bps, 50_000_000)

    def test_one_fails_other_succeeds(self):
        fail_fn = MagicMock(return_value=(-1, 0))
        ok_fn = MagicMock(return_value=(1, 10_000_000))
        m._configured_servers[:] = [("plex", "u1", "t1", fail_fn), ("jellyfin", "u2", "t2", ok_fn)]
        count, bps = m.get_sessions()
        self.assertEqual(count, 1)
        self.assertEqual(bps, 10_000_000)

    def test_all_fail_returns_minus_one(self):
        fail_fn = MagicMock(return_value=(-1, 0))
        m._configured_servers[:] = [("plex", "u1", "t1", fail_fn)]
        count, bps = m.get_sessions()
        self.assertEqual(count, -1)
        self.assertEqual(bps, 0)

    def test_backoff_skips_server(self):
        bt = m.BackoffTracker(300)
        bt.record_failure()
        m._server_backoffs["plex"] = bt
        plex_fn = MagicMock(return_value=(99, 99))
        ok_fn = MagicMock(return_value=(1, 10_000_000))
        m._configured_servers[:] = [("plex", "u1", "t1", plex_fn), ("jellyfin", "u2", "t2", ok_fn)]
        count, bps = m.get_sessions()
        self.assertEqual(count, 1)
        plex_fn.assert_not_called()

    def test_all_in_backoff_returns_minus_one(self):
        bt = m.BackoffTracker(300)
        bt.record_failure()
        m._server_backoffs["plex"] = bt
        m._configured_servers[:] = [("plex", "u1", "t1", MagicMock())]
        count, bps = m.get_sessions()
        self.assertEqual(count, -1)


# ---------------------------------------------------------------------------
# Status endpoint
# ---------------------------------------------------------------------------

class TestStatusEndpoint(unittest.TestCase):
    def test_status_handler_json(self):
        handler = MagicMock(spec=m._StatusHandler)
        handler.path = "/status"
        handler.wfile = MagicMock()
        m._StatusHandler.do_GET(handler)
        handler.send_response.assert_called_with(200)
        handler.send_header.assert_called_with("Content-Type", "application/json")

    def test_status_handler_metrics(self):
        handler = MagicMock(spec=m._StatusHandler)
        handler.path = "/metrics"
        handler.wfile = MagicMock()
        m._StatusHandler.do_GET(handler)
        handler.send_response.assert_called_with(200)
        handler.send_header.assert_called_with("Content-Type", "text/plain; version=0.0.4")

    def test_metrics_body_includes_new_series(self):
        handler = MagicMock(spec=m._StatusHandler)
        handler.path = "/metrics"
        handler.wfile = MagicMock()
        m._StatusHandler.do_GET(handler)
        body = b"".join(c.args[0] for c in handler.wfile.write.call_args_list).decode()
        for metric in ("qbt_flow_up ", "qbt_flow_build_info{", "qbt_flow_stream_bandwidth_bps ",
                       "qbt_flow_torrent_clients ", "qbt_flow_last_webhook_timestamp_seconds ",
                       "qbt_flow_state_info{"):
            self.assertIn(metric, body)

    def test_status_handler_root(self):
        handler = MagicMock(spec=m._StatusHandler)
        handler.path = "/"
        handler.wfile = MagicMock()
        m._StatusHandler.do_GET(handler)
        handler.send_response.assert_called_with(200)

    def test_status_handler_404(self):
        handler = MagicMock(spec=m._StatusHandler)
        handler.path = "/unknown"
        handler.wfile = MagicMock()
        m._StatusHandler.do_GET(handler)
        handler.send_response.assert_called_with(404)

    def test_start_status_server_disabled(self):
        orig = m.STATUS_PORT
        m.STATUS_PORT = 0
        result = m._start_status_server()
        self.assertIsNone(result)
        m.STATUS_PORT = orig

    def test_start_status_server_success(self):
        """Status server binds and returns a server object."""
        orig = m.STATUS_PORT
        m.STATUS_PORT = 19876  # unlikely to be in use
        try:
            server = m._start_status_server()
            self.assertIsNotNone(server)
            server.shutdown()
        finally:
            m.STATUS_PORT = orig

    def test_start_status_server_port_in_use(self):
        """OSError when port is already bound returns None."""
        orig = m.STATUS_PORT
        m.STATUS_PORT = 19877
        try:
            with patch("qbt_flow.HTTPServer", side_effect=OSError("Address already in use")):
                result = m._start_status_server()
            self.assertIsNone(result)
        finally:
            m.STATUS_PORT = orig

    def test_log_message_suppressed(self):
        handler = MagicMock(spec=m._StatusHandler)
        m._StatusHandler.log_message(handler, "test %s", "arg")
        # Should not raise — just suppresses output

    def test_webhook_post_sets_wake_event(self):
        m.wake_event.clear()
        orig_token = m.WEBHOOK_TOKEN
        m.WEBHOOK_TOKEN = ""
        self.addCleanup(setattr, m, "WEBHOOK_TOKEN", orig_token)
        self.addCleanup(m.wake_event.clear)
        handler = MagicMock(spec=m._StatusHandler)
        handler.path = "/webhook"
        handler.headers = {"Content-Length": "0"}
        m._StatusHandler.do_POST(handler)
        handler.send_response.assert_called_with(204)
        self.assertTrue(m.wake_event.is_set())

    def test_webhook_notify_alias(self):
        m.wake_event.clear()
        orig_token = m.WEBHOOK_TOKEN
        m.WEBHOOK_TOKEN = ""
        self.addCleanup(setattr, m, "WEBHOOK_TOKEN", orig_token)
        self.addCleanup(m.wake_event.clear)
        handler = MagicMock(spec=m._StatusHandler)
        handler.path = "/notify"
        handler.headers = {}
        m._StatusHandler.do_POST(handler)
        handler.send_response.assert_called_with(204)
        self.assertTrue(m.wake_event.is_set())

    def test_webhook_rejects_wrong_token(self):
        m.wake_event.clear()
        orig_token = m.WEBHOOK_TOKEN
        m.WEBHOOK_TOKEN = "secret"
        self.addCleanup(setattr, m, "WEBHOOK_TOKEN", orig_token)
        self.addCleanup(m.wake_event.clear)
        handler = MagicMock(spec=m._StatusHandler)
        handler.path = "/webhook"
        handler.headers = {}
        m._StatusHandler.do_POST(handler)
        handler.send_response.assert_called_with(403)
        self.assertFalse(m.wake_event.is_set())

    def test_webhook_accepts_correct_token_via_query(self):
        m.wake_event.clear()
        orig_token = m.WEBHOOK_TOKEN
        m.WEBHOOK_TOKEN = "secret"
        self.addCleanup(setattr, m, "WEBHOOK_TOKEN", orig_token)
        self.addCleanup(m.wake_event.clear)
        handler = MagicMock(spec=m._StatusHandler)
        handler.path = "/webhook?token=secret"
        handler.headers = {"Content-Length": "0"}
        m._StatusHandler.do_POST(handler)
        handler.send_response.assert_called_with(204)
        self.assertTrue(m.wake_event.is_set())

    def test_webhook_unknown_path_404(self):
        handler = MagicMock(spec=m._StatusHandler)
        handler.path = "/nope"
        handler.headers = {}
        m._StatusHandler.do_POST(handler)
        handler.send_response.assert_called_with(404)


# ---------------------------------------------------------------------------
# Ramp-up (integration via main loop)
# ---------------------------------------------------------------------------

class TestRampUp(unittest.TestCase):
    def setUp(self):
        self._orig_token = m.PLEX_TOKEN
        self._orig_inst  = m.QBT_INSTANCES
        self._orig_dry   = m.DRY_RUN
        self._orig_ramp  = m.RAMP_UP_STEPS
        self._orig_poll  = m.POLL_INTERVAL
        self._orig_poll_active = m.POLL_INTERVAL_ACTIVE
        m.last_dl_limit = None
        m.last_ul_limit = None
        m.last_racing_active = None
        m.POLL_INTERVAL = 0
        m.POLL_INTERVAL_ACTIVE = 0  # loop waits on wake_event(interval); keep it instant

    def tearDown(self):
        m.PLEX_TOKEN    = self._orig_token
        m.QBT_INSTANCES = self._orig_inst
        m.DRY_RUN       = self._orig_dry
        m.RAMP_UP_STEPS = self._orig_ramp
        m.POLL_INTERVAL = self._orig_poll
        m.POLL_INTERVAL_ACTIVE = self._orig_poll_active
        m.last_dl_limit = None
        m.last_ul_limit = None
        m.last_racing_active = None
        m.stop_event.clear()
        m.wake_event.clear()

    @patch("qbt_flow._start_status_server")
    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions")
    def test_ramp_up_starts_on_stream_drop(self, mock_sessions, mock_apply, _srv):
        """Streams → no streams with RAMP_UP_STEPS=3 triggers ramp-up."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.RAMP_UP_STEPS = 3

        # Cycle 1: 2 streams → throttle
        # Cycle 2: 0 streams → start ramp (step 1/3)
        # Cycle 3: 0 streams → ramp (step 2/3)
        # Cycle 4: 0 streams → unlimited
        call_count = [0]
        def sessions_side_effect():
            call_count[0] += 1
            if call_count[0] == 1:
                return (2, 50_000_000)
            return (0, 0)

        mock_sessions.side_effect = lambda: sessions_side_effect()

        apply_count = [0]
        def apply_side_effect(*args, **kwargs):
            apply_count[0] += 1
            # Set last_dl_limit to a throttled value on first call
            if apply_count[0] == 1:
                m.last_dl_limit = 50 * 1024 * 1024
                m.last_ul_limit = 25 * 1024 * 1024
            if apply_count[0] >= 5:  # enough iterations
                m.stop_event.set()

        mock_apply.side_effect = apply_side_effect

        with patch("sys.argv", ["prog", "--dry-run"]):
            m.main()

        # Check that RAMP-UP label was used
        labels = [c.args[2] for c in mock_apply.call_args_list]
        self.assertIn("RAMP-UP", labels)

    @patch("qbt_flow._start_status_server")
    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions")
    def test_ramp_cancelled_by_new_stream(self, mock_sessions, mock_apply, _srv):
        """New streams during ramp cancel the ramp."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.RAMP_UP_STEPS = 3

        call_count = [0]
        def sessions_side_effect():
            call_count[0] += 1
            if call_count[0] == 1:
                return (2, 50_000_000)  # streams active
            if call_count[0] == 2:
                return (0, 0)  # streams stop → ramp begins
            if call_count[0] == 3:
                return (1, 30_000_000)  # stream comes back → cancel ramp
            return (0, 0)

        mock_sessions.side_effect = lambda: sessions_side_effect()

        apply_count = [0]
        def apply_side_effect(*args, **kwargs):
            apply_count[0] += 1
            if apply_count[0] == 1:
                m.last_dl_limit = 50 * 1024 * 1024
                m.last_ul_limit = 25 * 1024 * 1024
            if apply_count[0] >= 5:
                m.stop_event.set()

        mock_apply.side_effect = apply_side_effect

        with patch("sys.argv", ["prog", "--dry-run"]):
            m.main()

        labels = [c.args[2] for c in mock_apply.call_args_list]
        self.assertIn("THROTTLE", labels)

    @patch("qbt_flow._start_status_server")
    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions", return_value=(0, 0))
    def test_ramp_disabled_when_zero_steps(self, mock_sessions, mock_apply, _srv):
        """RAMP_UP_STEPS=0 means instant unlimited."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.RAMP_UP_STEPS = 0
        m.stop_event.set()

        with patch("sys.argv", ["prog", "--dry-run"]):
            m.main()

        # Should NOT have any RAMP-UP labels
        labels = [c.args[2] for c in mock_apply.call_args_list if len(c.args) > 2]
        self.assertNotIn("RAMP-UP", labels)

    @patch("qbt_flow._start_status_server")
    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions")
    def test_ramp_overflow_goes_unlimited(self, mock_sessions, mock_apply, _srv):
        """Ramp-up doubling past max bandwidth jumps straight to NORMAL."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.RAMP_UP_STEPS = 10  # many steps so doubling overflows quickly
        orig_bw = m.TOTAL_BANDWIDTH_BPS
        m.TOTAL_BANDWIDTH_BPS = 100_000_000  # 100 Mbps → max_bw = 12.5 MB/s

        call_count = [0]
        def sessions_side_effect():
            call_count[0] += 1
            if call_count[0] == 1:
                return (1, 50_000_000)
            return (0, 0)

        mock_sessions.side_effect = lambda: sessions_side_effect()

        apply_count = [0]
        def apply_side_effect(*args, **kwargs):
            apply_count[0] += 1
            if apply_count[0] == 1:
                # Set high enough so doubling overflows max_bw (12.5 MB/s)
                m.last_dl_limit = 10_000_000  # 10 MB/s → *2 = 20 MB/s > 12.5
                m.last_ul_limit = 10_000_000
            if apply_count[0] >= 4:
                m.stop_event.set()

        mock_apply.side_effect = apply_side_effect

        try:
            with patch("sys.argv", ["prog", "--dry-run"]):
                m.main()
        finally:
            m.TOTAL_BANDWIDTH_BPS = orig_bw

        labels = [c.args[2] for c in mock_apply.call_args_list]
        # Overflow triggers immediate NORMAL instead of RAMP-UP
        self.assertIn("NORMAL", labels)

    @patch("qbt_flow._start_status_server")
    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions")
    def test_ramp_completes_naturally(self, mock_sessions, mock_apply, _srv):
        """Ramp with small limit completes all steps without overflowing."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.RAMP_UP_STEPS = 2  # 2 steps: one RAMP-UP, final → NORMAL

        call_count = [0]
        def sessions_side_effect():
            call_count[0] += 1
            if call_count[0] == 1:
                return (1, 50_000_000)
            return (0, 0)

        mock_sessions.side_effect = lambda: sessions_side_effect()

        apply_count = [0]
        def apply_side_effect(*args, **kwargs):
            apply_count[0] += 1
            if apply_count[0] == 1:
                # Small value so doubling stays well under max_bw
                m.last_dl_limit = 1_000_000   # 1 MB/s → *2 = 2 MB/s << 125 MB/s
                m.last_ul_limit = 500_000
            if apply_count[0] >= 5:
                m.stop_event.set()

        mock_apply.side_effect = apply_side_effect

        with patch("sys.argv", ["prog", "--dry-run"]):
            m.main()

        labels = [c.args[2] for c in mock_apply.call_args_list]
        # Should see RAMP-UP then NORMAL when ramp_remaining hits 0
        self.assertIn("RAMP-UP", labels)
        self.assertIn("NORMAL", labels)


# ---------------------------------------------------------------------------
# Main loop with backoff
# ---------------------------------------------------------------------------

class TestMainBackoff(unittest.TestCase):
    def setUp(self):
        self._orig_inst  = m.QBT_INSTANCES
        self._orig_dry   = m.DRY_RUN
        self._orig_ramp  = m.RAMP_UP_STEPS
        self._orig_poll  = m.POLL_INTERVAL
        self._orig_poll_active = m.POLL_INTERVAL_ACTIVE
        m.POLL_INTERVAL = 0
        m.POLL_INTERVAL_ACTIVE = 0

    def tearDown(self):
        m.QBT_INSTANCES = self._orig_inst
        m.DRY_RUN       = self._orig_dry
        m.RAMP_UP_STEPS = self._orig_ramp
        m.POLL_INTERVAL = self._orig_poll
        m.POLL_INTERVAL_ACTIVE = self._orig_poll_active
        m.stop_event.clear()
        m.wake_event.clear()

    @patch("qbt_flow._start_status_server")
    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions", return_value=(-1, 0))
    def test_unreachable_keep_no_apply(self, mock_sessions, mock_apply, _srv):
        """When all servers unreachable with 'keep', apply_limits is not called."""
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.UNREACHABLE_ACTION = "keep"
        m.RAMP_UP_STEPS = 0

        call_count = [0]
        original_wait = m.wake_event.wait
        def wait_and_stop(timeout):
            call_count[0] += 1
            if call_count[0] >= 2:
                m.stop_event.set()
            return original_wait(0)

        with patch.object(m.wake_event, "wait", side_effect=wait_and_stop), \
             patch("sys.argv", ["prog", "--dry-run"]):
            m.main()

        # get_sessions was polled
        self.assertTrue(mock_sessions.call_count >= 1)
        # With keep + dry-run, apply_limits should not be called
        mock_apply.assert_not_called()


# ---------------------------------------------------------------------------
# _validate_config — media server type
# ---------------------------------------------------------------------------

class TestValidateConfigServers(unittest.TestCase):
    def setUp(self):
        self._orig_servers = m._configured_servers[:]
        self._orig_inst = m.QBT_INSTANCES

    def tearDown(self):
        m._configured_servers[:] = self._orig_servers
        m.QBT_INSTANCES = self._orig_inst

    def test_no_servers_exits(self):
        m._configured_servers[:] = []
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        with self.assertRaises(SystemExit):
            m._validate_config()

    def test_plex_only_passes(self):
        m._configured_servers[:] = [("plex", "url", "tok", m.get_plex_sessions)]
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m._validate_config()  # must not raise

    def test_multiple_servers_pass(self):
        m._configured_servers[:] = [
            ("plex", "u1", "t1", m.get_plex_sessions),
            ("jellyfin", "u2", "t2", m.get_jellyfin_sessions),
        ]
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m._validate_config()  # must not raise

    def test_invalid_unreachable_action_exits(self):
        m._configured_servers[:] = [("plex", "url", "tok", m.get_plex_sessions)]
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        orig = m.UNREACHABLE_ACTION
        m.UNREACHABLE_ACTION = "banana"
        try:
            with self.assertRaises(SystemExit):
                m._validate_config()
        finally:
            m.UNREACHABLE_ACTION = orig

    def test_negative_headroom_fraction_exits(self):
        m._configured_servers[:] = [("plex", "url", "tok", m.get_plex_sessions)]
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        orig = m.QBT_HEADROOM_FRACTION
        m.QBT_HEADROOM_FRACTION = -0.1
        try:
            with self.assertRaises(SystemExit):
                m._validate_config()
        finally:
            m.QBT_HEADROOM_FRACTION = orig

    def test_upload_fraction_above_one_exits(self):
        m._configured_servers[:] = [("plex", "url", "tok", m.get_plex_sessions)]
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        orig = m.QBT_UPLOAD_FRACTION
        m.QBT_UPLOAD_FRACTION = 1.5
        try:
            with self.assertRaises(SystemExit):
                m._validate_config()
        finally:
            m.QBT_UPLOAD_FRACTION = orig


# ---------------------------------------------------------------------------
# _parse_speed — bare byte suffixes (Bug fix coverage)
# ---------------------------------------------------------------------------

class TestParseSpeedBareSuffixes(unittest.TestCase):
    """Bare byte suffixes without /s must parse correctly."""

    def test_bare_kb(self):
        self.assertEqual(m._parse_speed("500KB"), 500 * 1024)

    def test_bare_mb(self):
        self.assertEqual(m._parse_speed("10MB"), 10 * 1024 * 1024)

    def test_bare_gb(self):
        self.assertEqual(m._parse_speed("1GB"), 1024 ** 3)

    def test_bare_b(self):
        self.assertEqual(m._parse_speed("1024B"), 1024)

    def test_bare_kb_lowercase(self):
        self.assertEqual(m._parse_speed("500kb"), 500 * 1024)

    def test_bare_mb_lowercase(self):
        self.assertEqual(m._parse_speed("10mb"), 10 * 1024 * 1024)

    def test_bare_mb_mixed_case(self):
        self.assertEqual(m._parse_speed("10Mb"), 10 * 1024 * 1024)

    def test_fractional_bare_mb(self):
        self.assertAlmostEqual(m._parse_speed("1.5MB"), 1.5 * 1024 * 1024)

    def test_kb_s_still_works(self):
        """Existing KB/s suffix must not be broken."""
        self.assertEqual(m._parse_speed("512KB/s"), 512 * 1024)

    def test_mb_s_still_works(self):
        self.assertEqual(m._parse_speed("10MB/s"), 10 * 1024 * 1024)

    def test_mbps_still_works(self):
        """ISP-style Mbps (megabits) must not be confused with bare MB (megabytes)."""
        # 100Mbps = 100,000,000 bps (SI), not 100 * 1024^2
        self.assertEqual(m._parse_speed("100Mbps"), 100_000_000)

    def test_bare_suffix_env_threshold(self):
        """The config scenario that triggered the bug: 500KB threshold parses > 0."""
        self.assertGreater(m._parse_speed("500KB"), 0)


# ---------------------------------------------------------------------------
# get_sessions — backoff vs failure logging (Bug fix coverage)
# ---------------------------------------------------------------------------

class TestGetSessionsBackoffLogging(unittest.TestCase):
    def setUp(self):
        self._orig_servers  = m._configured_servers[:]
        self._orig_backoffs = dict(m._server_backoffs)
        m._server_backoffs.clear()

    def tearDown(self):
        m._configured_servers[:] = self._orig_servers
        m._server_backoffs.clear()
        m._server_backoffs.update(self._orig_backoffs)

    def test_all_in_backoff_returns_minus_one(self):
        """When all servers are in backoff, returns (-1, 0) without calling fetch."""
        bt = m.BackoffTracker(300)
        bt.record_failure()
        m._server_backoffs["plex"] = bt
        fetch_fn = MagicMock()
        m._configured_servers[:] = [("plex", "u", "t", fetch_fn)]
        count, bps = m.get_sessions()
        self.assertEqual(count, -1)
        fetch_fn.assert_not_called()

    def test_all_in_backoff_does_not_log_unreachable_warning(self):
        """Backoff-skip must use debug log, not the 'unreachable' warning."""
        bt = m.BackoffTracker(300)
        bt.record_failure()
        m._server_backoffs["plex"] = bt
        m._configured_servers[:] = [("plex", "u", "t", MagicMock())]
        with self.assertLogs("qbt_flow", level="WARNING") as cm:
            # Force at least one WARNING so assertLogs doesn't fail if none
            m.get_sessions()
            m.log.warning("sentinel")  # ensure at least one record
        # The only WARNING should be our sentinel, not "unreachable"
        warning_msgs = [r for r in cm.output if "unreachable" in r.lower()]
        self.assertEqual(len(warning_msgs), 0)

    def test_genuine_failure_logs_unreachable(self):
        """A real server failure (not backoff) must log 'unreachable' warning."""
        # No backoff set, server actually returns -1
        fetch_fn = MagicMock(return_value=(-1, 0))
        m._configured_servers[:] = [("plex", "u", "t", fetch_fn)]
        with self.assertLogs("qbt_flow", level="WARNING") as cm:
            m.get_sessions()
        unreachable_logs = [r for r in cm.output if "unreachable" in r.lower()]
        self.assertTrue(len(unreachable_logs) >= 1)

    def test_partial_backoff_still_serves_other_server(self):
        """One server in backoff, another healthy → returns healthy server data."""
        bt = m.BackoffTracker(300)
        bt.record_failure()
        m._server_backoffs["plex"] = bt
        plex_fn = MagicMock()
        jf_fn = MagicMock(return_value=(2, 40_000_000))
        m._configured_servers[:] = [
            ("plex", "u1", "t1", plex_fn),
            ("jellyfin", "u2", "t2", jf_fn),
        ]
        count, bps = m.get_sessions()
        self.assertEqual(count, 2)
        self.assertEqual(bps, 40_000_000)
        plex_fn.assert_not_called()


# ---------------------------------------------------------------------------
# main() — UNREACHABLE label not overwritten by RAMP-UP (Bug fix coverage)
# ---------------------------------------------------------------------------

class TestMainStatusLabelUnreachable(unittest.TestCase):
    def setUp(self):
        self._orig_token = m.PLEX_TOKEN
        self._orig_inst  = m.QBT_INSTANCES
        self._orig_dry   = m.DRY_RUN
        self._orig_ramp  = m.RAMP_UP_STEPS
        self._orig_poll  = m.POLL_INTERVAL
        self._orig_poll_active = m.POLL_INTERVAL_ACTIVE
        m.POLL_INTERVAL  = 0
        m.POLL_INTERVAL_ACTIVE = 0
        m.last_dl_limit  = None
        m.last_ul_limit  = None
        m.last_racing_active = None

    def tearDown(self):
        m.PLEX_TOKEN    = self._orig_token
        m.QBT_INSTANCES = self._orig_inst
        m.DRY_RUN       = self._orig_dry
        m.RAMP_UP_STEPS = self._orig_ramp
        m.POLL_INTERVAL = self._orig_poll
        m.POLL_INTERVAL_ACTIVE = self._orig_poll_active
        m.last_dl_limit = None
        m.last_ul_limit = None
        m.last_racing_active = None
        m.stop_event.clear()
        m.wake_event.clear()

    @patch("qbt_flow._start_status_server")
    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions")
    def test_unreachable_does_not_override_with_ramp_up_label(
        self, mock_sessions, mock_apply, _srv
    ):
        """If server becomes unreachable while a ramp was in progress, the
        status label must stay 'UNREACHABLE', not become 'RAMP-UP'."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.RAMP_UP_STEPS = 3

        call_count = [0]
        def sessions_side_effect():
            call_count[0] += 1
            if call_count[0] == 1:
                return (2, 50_000_000)   # cycle 1: streams
            if call_count[0] == 2:
                return (0, 0)            # cycle 2: streams drop → ramp begins
            m.stop_event.set()           # cycle 3: trigger exit after unreachable
            return (-1, 0)               # cycle 3+: server unreachable

        mock_sessions.side_effect = lambda: sessions_side_effect()

        apply_count = [0]
        def apply_side_effect(*args, **kwargs):
            apply_count[0] += 1
            if apply_count[0] == 1:
                m.last_dl_limit = 50 * 1024 * 1024
                m.last_ul_limit = 25 * 1024 * 1024

        mock_apply.side_effect = apply_side_effect

        with patch("sys.argv", ["prog", "--dry-run"]):
            m.main()

        # After the unreachable cycle the label must be UNREACHABLE, not RAMP-UP
        self.assertEqual(m._status["label"], "UNREACHABLE")

    @patch("qbt_flow._start_status_server")
    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions")
    def test_label_returns_to_normal_after_recovery(
        self, mock_sessions, mock_apply, _srv
    ):
        """After recovering from UNREACHABLE, label should reflect stream state."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.RAMP_UP_STEPS = 0

        call_count = [0]
        def sessions_side_effect():
            call_count[0] += 1
            if call_count[0] == 1:
                return (-1, 0)           # unreachable
            return (0, 0)               # recovered, no streams

        mock_sessions.side_effect = lambda: sessions_side_effect()

        apply_count = [0]
        def apply_side_effect(*args, **kwargs):
            apply_count[0] += 1
            if apply_count[0] >= 2:
                m.stop_event.set()

        mock_apply.side_effect = apply_side_effect

        with patch("sys.argv", ["prog", "--dry-run"]):
            m.main()

        self.assertIn(m._status["label"], ("NORMAL", "THROTTLE"))


# ---------------------------------------------------------------------------
# Integration: calculate_limits with QBT_HEADROOM_FRACTION=1.0 → unlimited DL
# ---------------------------------------------------------------------------

class TestCalculateLimitsHeadroomOne(unittest.TestCase):
    def setUp(self):
        self._orig_headroom = m.QBT_HEADROOM_FRACTION
        self._orig_bw = m.TOTAL_BANDWIDTH_BPS
        self._orig_ul = m.TOTAL_UPLOAD_BPS
        m.TOTAL_BANDWIDTH_BPS = 1_000_000_000
        m.TOTAL_UPLOAD_BPS    = 1_000_000_000
        m.QBT_UPLOAD_FRACTION = 0.9
        m.STREAM_OVERHEAD_FACTOR = 1.25
        m.MIN_QBT_DL_BYTES = 10 * 1024 * 1024
        m.MIN_QBT_UL_BYTES =  5 * 1024 * 1024

    def tearDown(self):
        m.QBT_HEADROOM_FRACTION = self._orig_headroom
        m.TOTAL_BANDWIDTH_BPS   = self._orig_bw
        m.TOTAL_UPLOAD_BPS      = self._orig_ul

    def test_headroom_one_gives_unlimited_dl(self):
        """QBT_HEADROOM_FRACTION=1.0 should result in DL=0 (unlimited)."""
        m.QBT_HEADROOM_FRACTION = 1.0
        dl, ul, _ = m.calculate_limits(2, 100_000_000)
        self.assertEqual(dl, m.MAX_QBT_DL_BYTES)  # 0

    def test_headroom_below_one_throttles_dl(self):
        """Fractions < 1.0 should cap DL."""
        m.QBT_HEADROOM_FRACTION = 0.5
        dl, ul, _ = m.calculate_limits(1, 0)
        self.assertGreater(dl, 0)
        self.assertLessEqual(dl, int(1_000_000_000 * 0.5 / 8))

    def test_ul_always_throttled_regardless_of_headroom(self):
        """UL throttle should apply even when DL is unlimited."""
        m.QBT_HEADROOM_FRACTION = 1.0
        dl, ul, _ = m.calculate_limits(2, 200_000_000)
        self.assertEqual(dl, 0)           # unlimited
        self.assertGreater(ul, 0)         # still throttled


# ---------------------------------------------------------------------------
# Integration: full calculate → apply pipeline
# ---------------------------------------------------------------------------

class TestCalculateApplyPipeline(unittest.TestCase):
    """Verify the calculate_limits → apply_limits pipeline produces consistent
    results end-to-end, catching any boundary or sign-flip issues."""

    def setUp(self):
        m.last_dl_limit = None
        m.last_ul_limit = None
        m.last_racing_active = None
        m.last_detail = None
        m.last_activity = {}
        m.DRY_RUN = False
        m.QBT_SPLIT_BETWEEN_INSTANCES = False
        m.QBT_DYNAMIC_SPLIT = False
        m.RACING_WINDOW_ENABLED = False
        m.TOTAL_BANDWIDTH_BPS   = 500_000_000   # 500 Mbps DL
        m.TOTAL_UPLOAD_BPS      = 100_000_000   #  100 Mbps UL
        m.QBT_HEADROOM_FRACTION = 0.8
        m.QBT_UPLOAD_FRACTION   = 0.9
        m.STREAM_OVERHEAD_FACTOR = 1.25
        m.MIN_QBT_DL_BYTES = 1 * 1024 * 1024
        m.MIN_QBT_UL_BYTES = 1 * 1024 * 1024

    def tearDown(self):
        m.last_dl_limit = None
        m.last_ul_limit = None
        m.last_racing_active = None
        m.last_detail = None
        m.last_activity = {}

    def _make_client(self):
        c = MagicMock()
        c.ensure_logged_in.return_value = True
        c.set_speed_limits.return_value = True
        c.base = "http://localhost:8080"
        c.cookie = "SID=test"
        return c

    def test_two_streams_at_4k_throttles_correctly(self):
        """2 streams × ~25 Mbps each = 50 Mbps reserved."""
        stream_bps = 2 * 25_000_000
        dl, ul, detail = m.calculate_limits(2, stream_bps)
        client = self._make_client()
        with patch.object(m, "clients", [client]):
            m.apply_limits(dl, ul, "THROTTLE", detail)
        called_dl, called_ul = client.set_speed_limits.call_args[0]
        # DL floor: max(0, 500M - 50M*1.25) * 0.8 / 8 = max(0, 437.5M) * 0.8 / 8
        expected_dl = int((500_000_000 - stream_bps * 1.25) * 0.8 / 8)
        self.assertEqual(called_dl, expected_dl)
        # UL: max(0, 100M - 62.5M) * 0.9 / 8
        expected_ul = max(int((100_000_000 - stream_bps * 1.25) * 0.9 / 8),
                          m.MIN_QBT_UL_BYTES)
        self.assertEqual(called_ul, expected_ul)

    def test_state_updated_after_pipeline(self):
        """last_dl_limit and last_ul_limit must reflect calculated values."""
        dl, ul, detail = m.calculate_limits(1, 10_000_000)
        client = self._make_client()
        with patch.object(m, "clients", [client]):
            m.apply_limits(dl, ul, "THROTTLE", detail)
        self.assertEqual(m.last_dl_limit, dl)
        self.assertEqual(m.last_ul_limit, ul)

    def test_massive_stream_clamps_to_floor(self):
        """Streams consuming more than line speed → min floor."""
        dl, ul, detail = m.calculate_limits(1, 10_000_000_000_000)
        client = self._make_client()
        with patch.object(m, "clients", [client]):
            m.apply_limits(dl, ul, "THROTTLE", detail)
        called_dl, called_ul = client.set_speed_limits.call_args[0]
        self.assertEqual(called_dl, m.MIN_QBT_DL_BYTES)
        self.assertEqual(called_ul, m.MIN_QBT_UL_BYTES)

    def test_zero_streams_gives_unlimited(self):
        """No streams + headroom=1.0 → 0/0 (unlimited)."""
        m.QBT_HEADROOM_FRACTION = 1.0
        dl, ul, _ = m.calculate_limits(0, 0)
        self.assertEqual(dl, 0)


# ---------------------------------------------------------------------------
# Integration: dynamic split with real torrent data flow
# ---------------------------------------------------------------------------

class TestDynamicSplitIntegration(unittest.TestCase):
    """End-to-end: qBt API → get_torrent_activity → apply_limits proportional split."""

    def setUp(self):
        m.last_dl_limit = None
        m.last_ul_limit = None
        m.last_racing_active = None
        m.last_detail = None
        m.last_activity = {}
        m.DRY_RUN = False
        m.QBT_SPLIT_BETWEEN_INSTANCES = True
        m.QBT_DYNAMIC_SPLIT = True
        m.RACING_WINDOW_ENABLED = False
        m.MIN_QBT_DL_BYTES = 1 * 1024 * 1024
        m.MIN_QBT_UL_BYTES = 1 * 1024 * 1024
        m.QBT_ACTIVE_DL_THRESHOLD = 0
        m.QBT_ACTIVE_UL_THRESHOLD = 0

    def tearDown(self):
        m.last_dl_limit = None
        m.last_ul_limit = None
        m.last_racing_active = None
        m.last_detail = None
        m.last_activity = {}
        m.QBT_DYNAMIC_SPLIT = False

    def _make_real_client(self, port, dl_torrents, ul_torrents):
        """Create a client whose _get_json calls return actual torrent data."""
        c = m.QbtClient("localhost", port, "admin", "pass")
        c.cookie = "SID=test"

        dl_data = [{"state": "downloading", "dlspeed": 5 * 1024 * 1024}
                   for _ in range(dl_torrents)]
        ul_data = [{"state": "uploading", "upspeed": 2 * 1024 * 1024}
                   for _ in range(ul_torrents)]

        def fake_get_json(path):
            if "filter=downloading" in path:
                return dl_data
            if "filter=seeding" in path:
                return ul_data
            return []

        c._get_json = fake_get_json
        c.ensure_logged_in = MagicMock(return_value=True)
        c.set_speed_limits = MagicMock(return_value=True)
        return c

    def test_3_vs_1_dl_gives_75_25_split(self):
        """3 active DL torrents vs 1 → client A gets 75%, client B gets 25%."""
        dl_budget = 100 * 1024 * 1024
        ul_budget = 40 * 1024 * 1024
        c1 = self._make_real_client(8080, dl_torrents=3, ul_torrents=1)
        c2 = self._make_real_client(8081, dl_torrents=1, ul_torrents=1)
        with patch.object(m, "clients", [c1, c2]):
            m.apply_limits(dl_budget, ul_budget, "THROTTLE")
        c1_dl, c1_ul = c1.set_speed_limits.call_args[0]
        c2_dl, c2_ul = c2.set_speed_limits.call_args[0]
        self.assertEqual(c1_dl, max(int(dl_budget * 3 / 4), m.MIN_QBT_DL_BYTES))
        self.assertEqual(c2_dl, max(int(dl_budget * 1 / 4), m.MIN_QBT_DL_BYTES))

    def test_threshold_filters_slow_torrents(self):
        """Torrents below threshold are excluded → treated as idle."""
        m.QBT_ACTIVE_DL_THRESHOLD = 10 * 1024 * 1024  # 10 MB/s

        # Both clients have torrents downloading at 5 MB/s, below the 10 MB/s threshold
        dl_budget = 100 * 1024 * 1024
        ul_budget = 40 * 1024 * 1024
        c1 = self._make_real_client(8080, dl_torrents=2, ul_torrents=0)
        c2 = self._make_real_client(8081, dl_torrents=1, ul_torrents=0)
        with patch.object(m, "clients", [c1, c2]):
            m.apply_limits(dl_budget, ul_budget, "THROTTLE")
        # Both are below threshold → all-idle fallback → equal split
        c1_dl, _ = c1.set_speed_limits.call_args[0]
        c2_dl, _ = c2.set_speed_limits.call_args[0]
        self.assertEqual(c1_dl, dl_budget // 2)
        self.assertEqual(c2_dl, dl_budget // 2)


# ---------------------------------------------------------------------------
# Integration: full main() loop cycles — multi-cycle scenario
# ---------------------------------------------------------------------------

class TestMainLoopMultiCycle(unittest.TestCase):
    """Multi-cycle integration tests for the main polling loop."""

    def setUp(self):
        self._orig_token = m.PLEX_TOKEN
        self._orig_inst  = m.QBT_INSTANCES
        self._orig_dry   = m.DRY_RUN
        self._orig_ramp  = m.RAMP_UP_STEPS
        self._orig_poll  = m.POLL_INTERVAL
        self._orig_poll_active = m.POLL_INTERVAL_ACTIVE
        m.POLL_INTERVAL  = 0
        m.POLL_INTERVAL_ACTIVE = 0
        m.last_dl_limit  = None
        m.last_ul_limit  = None
        m.last_racing_active = None

    def tearDown(self):
        m.PLEX_TOKEN    = self._orig_token
        m.QBT_INSTANCES = self._orig_inst
        m.DRY_RUN       = self._orig_dry
        m.RAMP_UP_STEPS = self._orig_ramp
        m.POLL_INTERVAL = self._orig_poll
        m.POLL_INTERVAL_ACTIVE = self._orig_poll_active
        m.last_dl_limit = None
        m.last_ul_limit = None
        m.last_racing_active = None
        m.stop_event.clear()
        m.wake_event.clear()

    @patch("qbt_flow._start_status_server")
    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions")
    def test_throttle_then_normal_cycle(self, mock_sessions, mock_apply, _srv):
        """Streams → throttle; streams stop → NORMAL. Verifies label sequence."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.RAMP_UP_STEPS = 0

        call_count = [0]
        def sessions_side_effect():
            call_count[0] += 1
            if call_count[0] == 1:
                return (1, 20_000_000)  # throttle
            return (0, 0)               # normal

        mock_sessions.side_effect = lambda: sessions_side_effect()

        apply_count = [0]
        def apply_side_effect(*args, **kwargs):
            apply_count[0] += 1
            if apply_count[0] >= 2:
                m.stop_event.set()

        mock_apply.side_effect = apply_side_effect

        with patch("sys.argv", ["prog", "--dry-run"]):
            m.main()

        labels = [c.args[2] for c in mock_apply.call_args_list]
        self.assertIn("THROTTLE", labels)
        self.assertIn("NORMAL", labels)

    @patch("qbt_flow._start_status_server")
    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions")
    def test_unreachable_then_streams_resumes_throttle(
        self, mock_sessions, mock_apply, _srv
    ):
        """UNREACHABLE → streams active → THROTTLE applied."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.RAMP_UP_STEPS = 0
        m.UNREACHABLE_ACTION = "keep"

        call_count = [0]
        def sessions_side_effect():
            call_count[0] += 1
            if call_count[0] == 1:
                return (-1, 0)           # unreachable
            return (2, 40_000_000)       # recovered with streams

        mock_sessions.side_effect = lambda: sessions_side_effect()

        apply_count = [0]
        def apply_side_effect(*args, **kwargs):
            apply_count[0] += 1
            if apply_count[0] >= 1:
                m.stop_event.set()

        mock_apply.side_effect = apply_side_effect

        with patch("sys.argv", ["prog", "--dry-run"]):
            m.main()

        labels = [c.args[2] for c in mock_apply.call_args_list]
        self.assertIn("THROTTLE", labels)

    @patch("qbt_flow._start_status_server")
    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions")
    def test_status_streams_count_tracked(self, mock_sessions, mock_apply, _srv):
        """_status['streams'] reflects the last seen stream count."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.RAMP_UP_STEPS = 0

        mock_sessions.return_value = (3, 60_000_000)

        def stop(*args, **kwargs):
            m.stop_event.set()

        mock_apply.side_effect = stop

        with patch("sys.argv", ["prog", "--dry-run"]):
            m.main()

        self.assertEqual(m._status["streams"], 3)

    @patch("qbt_flow._start_status_server")
    @patch("qbt_flow.apply_limits")
    @patch("qbt_flow.get_sessions", return_value=(0, 0))
    def test_shutdown_applies_unlimited_even_in_dry_run_off(
        self, mock_sessions, mock_apply, _srv
    ):
        """On exit, apply_limits(0, 0, 'SHUTDOWN', force=True) is called."""
        m.PLEX_TOKEN    = "test-token"
        m.QBT_INSTANCES = [("h", 8080, "u", "p", "http")]
        m.RAMP_UP_STEPS = 0
        m.stop_event.set()   # exit immediately

        with patch("sys.argv", ["prog"]):   # NOT --dry-run
            m.main()

        shutdown = [c for c in mock_apply.call_args_list if "SHUTDOWN" in str(c)]
        self.assertTrue(len(shutdown) > 0)
        # Verify force=True
        kw = shutdown[0].kwargs
        args = shutdown[0].args
        force_val = kw.get("force") or (len(args) > 3 and args[3])
        self.assertTrue(force_val)


# ---------------------------------------------------------------------------
# MAX_QBT_DL / MAX_QBT_UL — ceiling that also applies when nothing is streaming
# ---------------------------------------------------------------------------

MB = 1024 * 1024


class TestSpeedLimitParsing(unittest.TestCase):
    def test_byte_settings_accept_bit_suffixes(self):
        code = ("import qbt_flow as m; print(m.MIN_QBT_DL_BYTES, m.MIN_QBT_UL_BYTES, "
                "m.MAX_QBT_DL_BYTES, m.RACING_NON_RACING_DL_LIMIT, "
                "m.RACING_NON_RACING_UL_LIMIT, m.QBT_ACTIVE_DL_THRESHOLD, "
                "m.QBT_ACTIVE_UL_THRESHOLD)")
        env = dict(os.environ, LOG_FILE="", **{key: "40Mbps" for key in (
            "MIN_QBT_DL", "MIN_QBT_UL", "MAX_QBT_DL", "RACING_NON_RACING_DL_LIMIT",
            "RACING_NON_RACING_UL_LIMIT", "QBT_ACTIVE_DL_THRESHOLD",
            "QBT_ACTIVE_UL_THRESHOLD")})
        result = subprocess.run([sys.executable, "-c", code], env=env, text=True,
                                cwd=str(Path(m.__file__).parent),
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertEqual(result.stdout.split(), ["5000000"] * 7)

    def _parse(self, value):
        with patch.dict("os.environ", {"MAX_QBT_UL": value}):
            return m._env_speed_limit("MAX_QBT_UL")

    def test_unset_is_unlimited(self):
        with patch.dict("os.environ"):
            os.environ.pop("MAX_QBT_UL", None)
            self.assertEqual(m._env_speed_limit("MAX_QBT_UL"), 0)

    def test_byte_suffixes(self):
        self.assertEqual(self._parse("5MB/s"), 5 * MB)
        self.assertEqual(self._parse("512KB"), 512 * 1024)

    def test_bit_suffixes_are_converted_to_bytes(self):
        self.assertEqual(self._parse("40Mbps"), 5_000_000)
        self.assertEqual(self._parse("1 Gbps"), 125_000_000)

    def test_plain_number_is_bytes(self):
        self.assertEqual(self._parse("5000000"), 5_000_000)

    def test_zero_empty_negative_and_garbage_are_unlimited(self):
        for value in ("0", "", "-1", "fast"):
            self.assertEqual(self._parse(value), 0, value)


class _CeilingTestCase(unittest.TestCase):
    """Overrides module globals for one test and restores them afterwards."""

    DEFAULTS = dict(
        MAX_QBT_DL_BYTES=0, MAX_QBT_UL_BYTES=0,
        MIN_QBT_DL_BYTES=10 * MB, MIN_QBT_UL_BYTES=5 * MB,
        TOTAL_BANDWIDTH_BPS=1_000_000_000, TOTAL_UPLOAD_BPS=1_000_000_000,
        QBT_HEADROOM_FRACTION=1.0, QBT_UPLOAD_FRACTION=0.9,
        STREAM_OVERHEAD_FACTOR=1.25,
        QBT_SPLIT_BETWEEN_INSTANCES=True, QBT_DYNAMIC_SPLIT=False,
        QBT_RESPECT_ALT_LIMITS=False, RACING_WINDOW_ENABLED=False,
        RACING_INSTANCE_PORT=39001,
        RACING_NON_RACING_DL_LIMIT=MB, RACING_NON_RACING_UL_LIMIT=MB,
        PLEX_TOKEN="test-token", QBT_INSTANCES=[("h", 8080, "u", "p", "http")],
        UNREACHABLE_ACTION="keep", RAMP_UP_STEPS=3, DRY_RUN=False,
        last_dl_limit=None, last_ul_limit=None, last_racing_active=None,
        last_detail=None, last_activity={}, last_alt_skipped=False,
        last_apply_failed=False,
    )

    def setUp(self):
        self.configure(**self.DEFAULTS)
        m._status["label"] = "NORMAL"
        m.stop_event.clear()
        m.wake_event.clear()
        self.addCleanup(m.stop_event.clear)
        self.addCleanup(m.wake_event.clear)

    def configure(self, **values):
        for name, value in values.items():
            patcher = patch.object(m, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def make_clients(self, *activity):
        """One mock client per (dl_count, ul_count); the first is the racer."""
        clients = []
        for i, counts in enumerate(activity):
            client = MagicMock()
            client.base = "http://localhost:%d" % (39001 + i)
            client.ensure_logged_in.return_value = True
            client.set_speed_limits.return_value = True
            client.get_torrent_activity.return_value = counts
            clients.append(client)
        self.configure(clients=clients)
        return clients

    @staticmethod
    def limits(clients):
        return [c.set_speed_limits.call_args[0] for c in clients]


class TestCeilingCalculateLimits(_CeilingTestCase):
    def test_ceiling_applies_while_streaming(self):
        self.configure(MAX_QBT_DL_BYTES=20 * MB, MAX_QBT_UL_BYTES=8 * MB)
        self.assertEqual(m.calculate_limits(1, 10_000_000)[:2], (20 * MB, 8 * MB))

    def test_stream_throttle_below_ceiling_wins(self):
        self.configure(TOTAL_UPLOAD_BPS=100_000_000, MAX_QBT_UL_BYTES=11 * MB)
        _, ul, _ = m.calculate_limits(1, 40_000_000)
        self.assertEqual(ul, int(50_000_000 * 0.9 / 8))

    def test_ceiling_wins_over_floor(self):
        self.configure(MAX_QBT_UL_BYTES=2 * MB)
        _, ul, _ = m.calculate_limits(1, 10_000_000_000)
        self.assertEqual(ul, 2 * MB)

    def test_ceiling_applies_to_download_headroom(self):
        self.configure(QBT_HEADROOM_FRACTION=0.8, MAX_QBT_DL_BYTES=20 * MB)
        dl, _, _ = m.calculate_limits(1, 0)
        self.assertEqual(dl, 20 * MB)

    def test_zero_budget_is_not_mistaken_for_unlimited(self):
        self.configure(MIN_QBT_UL_BYTES=0, MAX_QBT_UL_BYTES=2 * MB)
        _, ul, _ = m.calculate_limits(1, 10_000_000_000)
        self.assertEqual(ul, 2 * MB)


class TestCeilingApplyLimits(_CeilingTestCase):
    def apply_normal(self):
        m.apply_limits(m.MAX_QBT_DL_BYTES, m.MAX_QBT_UL_BYTES, "NORMAL")

    def test_single_instance_gets_full_ceiling(self):
        self.configure(MAX_QBT_DL_BYTES=40 * MB, MAX_QBT_UL_BYTES=2 * MB)
        clients = self.make_clients((1, 1))
        self.apply_normal()
        self.assertEqual(self.limits(clients), [(40 * MB, 2 * MB)])

    def test_only_one_direction_capped(self):
        self.configure(MAX_QBT_UL_BYTES=2 * MB)
        clients = self.make_clients((1, 1), (1, 1))
        self.apply_normal()
        self.assertEqual(self.limits(clients), [(0, MB), (0, MB)])

    def test_floor_does_not_push_split_over_ceiling(self):
        # MIN is 10/5 MB/s per instance, more than the whole ceiling.
        self.configure(MAX_QBT_DL_BYTES=8 * MB, MAX_QBT_UL_BYTES=4 * MB)
        clients = self.make_clients((1, 1), (1, 1))
        self.apply_normal()
        self.assertEqual(self.limits(clients), [(4 * MB, 2 * MB)] * 2)

    def test_no_split_gives_each_instance_the_ceiling(self):
        self.configure(MAX_QBT_DL_BYTES=8 * MB, MAX_QBT_UL_BYTES=4 * MB,
                       QBT_SPLIT_BETWEEN_INSTANCES=False)
        clients = self.make_clients((1, 1), (1, 1))
        self.apply_normal()
        self.assertEqual(self.limits(clients), [(8 * MB, 4 * MB)] * 2)

    def test_idle_instance_does_not_eat_into_active_share(self):
        self.configure(MAX_QBT_DL_BYTES=8 * MB, MAX_QBT_UL_BYTES=4 * MB,
                       QBT_DYNAMIC_SPLIT=True)
        clients = self.make_clients((3, 3), (0, 0))
        self.apply_normal()
        self.assertEqual(self.limits(clients), [(8 * MB, 4 * MB), (4 * MB, 2 * MB)])

    def test_zero_floor_does_not_strangle_idle_instance(self):
        # 0 means unlimited, so it must become the ceiling's share, not ~0 B/s.
        self.configure(MAX_QBT_UL_BYTES=4 * MB, MIN_QBT_UL_BYTES=0,
                       QBT_DYNAMIC_SPLIT=True)
        clients = self.make_clients((1, 1), (0, 0))
        self.apply_normal()
        self.assertEqual([ul for _, ul in self.limits(clients)], [4 * MB, 2 * MB])

    def test_active_total_never_exceeds_ceiling(self):
        """Sweep split modes, floors, racing and torrent counts."""
        combos = itertools.product(
            (1, 2, 3),                             # instances
            (300 * 1024, 3 * MB, 50 * MB),         # ceiling
            (0, 5 * MB),                           # floor
            (0, MB),                               # non-racing cap
            (False, True),                         # dynamic split
            (False, True),                         # racing window
            ((1, 1, 1), (500, 1, 0), (0, 0, 0)),   # active torrents
            (1.0, 0.1),                            # budget as part of ceiling
        )
        for n, ceiling, floor, race_cap, dynamic, racing, counts, part in combos:
            with self.subTest(n=n, ceiling=ceiling, floor=floor, race_cap=race_cap,
                              dynamic=dynamic, racing=racing, counts=counts, part=part), \
                 patch.multiple(m, MAX_QBT_DL_BYTES=ceiling, MAX_QBT_UL_BYTES=ceiling,
                                MIN_QBT_DL_BYTES=floor, MIN_QBT_UL_BYTES=floor,
                                RACING_NON_RACING_DL_LIMIT=race_cap,
                                RACING_NON_RACING_UL_LIMIT=race_cap,
                                QBT_DYNAMIC_SPLIT=dynamic, last_dl_limit=None), \
                 patch.object(m, "_is_racing_window", return_value=racing):
                clients = self.make_clients(*[(c, c) for c in counts[:n]])
                m.apply_limits(int(ceiling * part), int(ceiling * part), "NORMAL")
                got = self.limits(clients)
                idle_matters = dynamic and not racing and any(counts[:n])
                for direction in (0, 1):
                    shares = [g[direction] for g in got]
                    self.assertTrue(all(1 < s <= ceiling for s in shares), shares)
                    active = [s for s, c in zip(shares, counts) if c or not idle_matters]
                    self.assertLessEqual(sum(active), ceiling)


@patch("qbt_flow._start_status_server")
@patch("qbt_flow.apply_limits")
@patch("qbt_flow.get_sessions")
class TestCeilingMainLoop(_CeilingTestCase):
    def run_main(self, mock_sessions, mock_apply, sessions, argv=("prog",)):
        """Run main() over *sessions*, returning (dl, ul, label) per apply."""
        remaining = list(sessions)

        def next_session():
            result = remaining.pop(0)
            if not remaining:
                m.stop_event.set()
            return result

        def record(dl, ul, *_args, **_kwargs):
            m.last_dl_limit, m.last_ul_limit = dl, ul

        mock_sessions.side_effect = next_session
        mock_apply.side_effect = record
        with patch("sys.argv", list(argv)), \
             patch.object(m.wake_event, "wait", return_value=False):
            m.main()
        return [c.args[:3] for c in mock_apply.call_args_list]

    def test_idle_uses_ceiling_and_keeps_it_on_shutdown(self, sessions, apply, _srv):
        self.configure(MAX_QBT_DL_BYTES=40 * MB, MAX_QBT_UL_BYTES=2 * MB)
        self.assertEqual(self.run_main(sessions, apply, [(0, 0)]), [
            (40 * MB, 2 * MB, "NORMAL"), (40 * MB, 2 * MB, "SHUTDOWN")])

    def test_default_is_still_unlimited(self, sessions, apply, _srv):
        self.assertEqual(self.run_main(sessions, apply, [(0, 0)]), [
            (0, 0, "NORMAL"), (0, 0, "SHUTDOWN")])

    def test_unreachable_unlimited_respects_ceiling(self, sessions, apply, _srv):
        self.configure(MAX_QBT_UL_BYTES=2 * MB, UNREACHABLE_ACTION="unlimited")
        self.assertEqual(self.run_main(sessions, apply, [(-1, 0)])[0],
                         (0, 2 * MB, "NORMAL"))

    def test_ramp_up_never_exceeds_ceiling(self, sessions, apply, _srv):
        self.configure(MAX_QBT_DL_BYTES=40 * MB, MAX_QBT_UL_BYTES=40 * MB,
                       TOTAL_UPLOAD_BPS=400_000_000, RAMP_UP_STEPS=6)
        calls = self.run_main(
            sessions, apply, [(1, 250_000_000)] + [(0, 0)] * 6)
        throttled = calls[0][1]
        self.assertLess(throttled, 10 * MB)
        # Download is at its ceiling throughout, and must not end the upload ramp.
        self.assertEqual(calls[1:4], [
            (40 * MB, throttled * 2, "RAMP-UP"),
            (40 * MB, throttled * 4, "RAMP-UP"),
            (40 * MB, 40 * MB, "NORMAL"),
        ])
        self.assertTrue(all(dl <= 40 * MB and ul <= 40 * MB for dl, ul, _ in calls))


if __name__ == "__main__":
    unittest.main(verbosity=2)
