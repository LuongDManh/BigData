"""Unit Tests for Attention Metrics (Z_diurnal, Z_daily, Cold-Start, Dense Zero-Filled ACF & Langlinks)."""

from __future__ import annotations

import math
import unittest

from src.ingestion.langlinks_parser import unescape_mysql_str
from src.processing.constants import ALPHA_DAILY, ALPHA_HOURLY, BETA_GROWTH, min_recurring_active_hours


def z_diurnal(views: float, mu: float | None, sigma: float | None) -> float:
    m = 0.0 if mu is None else mu
    s = 0.0 if sigma is None else sigma
    return (views - m) / (s + ALPHA_HOURLY)


def growth_ratio(views: float, mu: float | None) -> float:
    m = 0.0 if mu is None else mu
    return (views + BETA_GROWTH) / (m + BETA_GROWTH)


def z_daily(day_views: float, mu_day: float | None, sigma_day: float | None) -> float:
    m = 0.0 if mu_day is None else mu_day
    s = 0.0 if sigma_day is None else sigma_day
    return (day_views - m) / (s + ALPHA_DAILY)


def pearson_acf(series: list[float], lag: int) -> float:
    xs = series[lag:]
    ys = series[:-lag]
    mx = sum(xs) / len(xs)
    my = sum(ys) / len(ys)
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    den = math.sqrt(sum((x - mx) ** 2 for x in xs) * sum((y - my) ** 2 for y in ys))
    return num / den if den > 0 else 0.0


class TestAttentionMetrics(unittest.TestCase):
    def test_cold_start_z_diurnal_and_growth_ratio(self) -> None:
        self.assertAlmostEqual(z_diurnal(500.0, None, None), 100.0, places=4)
        self.assertAlmostEqual(growth_ratio(500.0, None), 26.0, places=4)
        self.assertAlmostEqual(z_diurnal(120.0, 100.0, 15.0), 1.0, places=4)

    def test_z_daily_sustained_formula(self) -> None:
        self.assertAlmostEqual(z_daily(10000.0, 1000.0, 500.0), 15.0, places=4)
        self.assertAlmostEqual(z_daily(1000.0, None, None), 10.0, places=4)

    def test_dense_zero_filled_acf_captures_24h_periodicity(self) -> None:
        dense_series = [100.0 if (h % 24) in (12, 13, 14) else 0.0 for h in range(168)]
        self.assertGreater(pearson_acf(dense_series, 24), 0.99)

    def test_langlinks_mysql_unescape(self) -> None:
        self.assertEqual(unescape_mysql_str("Typhoon Yagi (2024)"), "Typhoon_Yagi_(2024)")
        self.assertEqual(unescape_mysql_str("Newton\\'s laws"), "Newton's_laws")

    def test_min_recurring_active_hours_scales_to_full_year(self) -> None:
        self.assertEqual(min_recurring_active_hours(24 * 14), 48)
        self.assertEqual(min_recurring_active_hours(24 * 76), 50)
        self.assertEqual(min_recurring_active_hours(24 * 366), 240)


if __name__ == "__main__":
    unittest.main()
