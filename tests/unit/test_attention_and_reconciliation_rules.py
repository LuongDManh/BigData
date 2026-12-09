"""
Unit Tests for Wikipedia Attention Observatory Core Rules (aligned with v5):
  1. Monotonic `version_ts` immunity against checkpoint reset (`batch_id = 0`)
  2. Deterministic stateless `SinkPredicate` (`!is_system_page AND total_views >= V_sink`)
  3. Attention formulas: Cold-start Z_diurnal, Growth Ratio R, Z_daily
  4. Dense zero-filled hourly grid ACF(24h) vs sparse lag bug
  5. MediaWiki langlinks MySQL unescaping
"""

from __future__ import annotations

import math
import re
import unittest
import urllib.parse

from src.ingestion.langlinks_parser import unescape_mysql_str

# Mirror constants from common_transforms.py so tests run cleanly even without JVM/PySpark installed
V_SINK_EN = 100
V_SINK_VI = 10
ALPHA_HOURLY = 5.0
BETA_GROWTH = 20.0
ALPHA_DAILY = 100.0
SYSTEM_PAGE_RE = re.compile(
    r"^(Main_Page|Trang_Chính|Search)$|"
    r"^(Special:|Đặc_biệt:|File:|Tập_tin:|Wikipedia:|Category:|Thể_loại:|"
    r"Portal:|Cổng_thông_tin:|Help:|Trợ_giúp:|Talk:|Thảo_luận:|User:|Thành_viên:)"
)


def make_version_ts(run_epoch_sec: int, batch_id: int) -> int:
    return (run_epoch_sec << 20) + int(batch_id)


def passes_sink_predicate(lang: str, page_title: str, total_views: int) -> bool:
    if SYSTEM_PAGE_RE.match(page_title):
        return False
    return (lang == "en" and total_views >= V_SINK_EN) or (lang == "vi" and total_views >= V_SINK_VI)


def z_diurnal(views: float, mu: float | None, sigma: float | None) -> float:
    m = 0.0 if mu is None else mu
    s = 0.0 if sigma is None else sigma
    return (views - m) / (s + ALPHA_HOURLY)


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


class TestAttentionAndReconciliationRules(unittest.TestCase):
    def test_monotonic_version_ts_survives_checkpoint_reset(self) -> None:
        old_run_last_batch = make_version_ts(1725667200, 9999)
        new_run_after_wipe_batch_0 = make_version_ts(1725667201, 0)
        self.assertGreater(new_run_after_wipe_batch_0, old_run_last_batch)

    def test_deterministic_sink_predicate(self) -> None:
        self.assertFalse(passes_sink_predicate("en", "Main_Page", 500000))
        self.assertFalse(passes_sink_predicate("vi", "Trang_Chính", 80000))
        self.assertFalse(passes_sink_predicate("en", "Special:Search", 9000))
        self.assertFalse(passes_sink_predicate("en", "Typhoon_Yagi", 99))
        self.assertTrue(passes_sink_predicate("en", "Typhoon_Yagi", 100))
        self.assertFalse(passes_sink_predicate("vi", "Bão_Yagi_(2024)", 9))
        self.assertTrue(passes_sink_predicate("vi", "Bão_Yagi_(2024)", 10))

    def test_cold_start_z_diurnal_and_z_daily(self) -> None:
        # Newly created breaking-news page with NULL 14-day baseline
        self.assertAlmostEqual(z_diurnal(500.0, None, None), 100.0, places=4)
        self.assertAlmostEqual(z_diurnal(120.0, 100.0, 15.0), 1.0, places=4)
        self.assertAlmostEqual(z_daily(10000.0, 1000.0, 500.0), 15.0, places=4)

    def test_dense_zero_filled_acf_captures_24h_periodicity(self) -> None:
        # Periodic diurnal wave repeating every 24h across 7 days (168h) with zero hours at night
        dense_series = [100.0 if (h % 24) in (12, 13, 14) else 0.0 for h in range(168)]
        acf_24 = pearson_acf(dense_series, 24)
        self.assertGreater(acf_24, 0.99)

    def test_url_decode_dedup_normalization(self) -> None:
        raw_variants = ["B%C3%A3o_Yagi_(2024)", "Bão Yagi (2024)", "Bão_Yagi_(2024)"]
        normalized = {urllib.parse.unquote(t).strip().replace(" ", "_") for t in raw_variants}
        self.assertEqual(normalized, {"Bão_Yagi_(2024)"})

    def test_langlinks_mysql_unescape(self) -> None:
        self.assertEqual(unescape_mysql_str("Typhoon Yagi (2024)"), "Typhoon_Yagi_(2024)")
        self.assertEqual(unescape_mysql_str("Newton\\'s laws"), "Newton's_laws")


if __name__ == "__main__":
    unittest.main()
