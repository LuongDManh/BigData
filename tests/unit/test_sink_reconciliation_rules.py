"""Unit Tests for Deterministic SinkPredicate & Monotonic version_ts Reconciliation Rules."""

from __future__ import annotations

import unittest

from src.processing.constants import (
    V_MIN_EN,
    V_MIN_VI,
    V_SINK_EN,
    V_SINK_VI,
    make_version_ts,
    passes_sink_predicate,
)


class TestSinkReconciliationRules(unittest.TestCase):
    def test_v_min_is_5x_v_sink(self) -> None:
        self.assertEqual(V_MIN_EN, 5 * V_SINK_EN)
        self.assertEqual(V_MIN_VI, 5 * V_SINK_VI)

    def test_monotonic_version_ts_survives_checkpoint_reset(self) -> None:
        old_run_last_batch = make_version_ts(1725667200, 9999)
        new_run_after_wipe_batch_0 = make_version_ts(1725667201, 0)
        self.assertGreater(new_run_after_wipe_batch_0, old_run_last_batch)

    def test_deterministic_sink_predicate(self) -> None:
        self.assertFalse(passes_sink_predicate("en", "Main_Page", 500000))
        self.assertFalse(passes_sink_predicate("vi", "Trang_Chính", 80000))
        self.assertFalse(passes_sink_predicate("en", "Special:Search", 9000))
        self.assertFalse(passes_sink_predicate("en", "Typhoon_Yagi", V_SINK_EN - 1))
        self.assertTrue(passes_sink_predicate("en", "Typhoon_Yagi", V_SINK_EN))
        self.assertFalse(passes_sink_predicate("vi", "Bão_Yagi_(2024)", V_SINK_VI - 1))
        self.assertTrue(passes_sink_predicate("vi", "Bão_Yagi_(2024)", V_SINK_VI))


if __name__ == "__main__":
    unittest.main()
