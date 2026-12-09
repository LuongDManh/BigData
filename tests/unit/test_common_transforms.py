"""Unit Tests for common_transforms (Spark 3.5.3 URL-decode rules, SYSTEM_PAGE_REGEX & PySpark pipeline)."""

from __future__ import annotations

import shutil
import unittest
import urllib.parse

from src.processing.constants import SYSTEM_PAGE_RE, TARGET_DOMAINS

try:
    import pyspark  # noqa: F401
    HAS_PYSPARK = shutil.which("java") is not None
except ImportError:
    HAS_PYSPARK = False


class TestCommonTransformRules(unittest.TestCase):
    def test_target_domains_en_vi_only(self) -> None:
        self.assertEqual(set(TARGET_DOMAINS), {"en", "en.m", "vi", "vi.m"})

    def test_system_page_regex_exact_and_prefix(self) -> None:
        self.assertIsNotNone(SYSTEM_PAGE_RE.match("Main_Page"))
        self.assertIsNotNone(SYSTEM_PAGE_RE.match("Trang_Chính"))
        self.assertIsNotNone(SYSTEM_PAGE_RE.match("Special:Search"))
        self.assertIsNotNone(SYSTEM_PAGE_RE.match("Đặc_biệt:Tìm_kiếm"))
        self.assertIsNone(SYSTEM_PAGE_RE.match("Bão_Yagi_(2024)"))
        self.assertIsNone(SYSTEM_PAGE_RE.match("C++"))

    def test_url_decode_dedup_normalization(self) -> None:
        raw_variants = ["B%C3%A3o_Yagi_(2024)", "Bão Yagi (2024)", "Bão_Yagi_(2024)"]
        normalized = {urllib.parse.unquote(t).strip().replace(" ", "_") for t in raw_variants}
        self.assertEqual(normalized, {"Bão_Yagi_(2024)"})


@unittest.skipUnless(HAS_PYSPARK, "Requires Java + pyspark installed.")
class TestCommonTransformsPySpark(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from src.processing.spark_session_factory import build_lakehouse_spark
        cls.spark = build_lakehouse_spark("UnitTest-CommonTransforms", local_mode=True)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_parse_dedup_and_sink_filter(self) -> None:
        from pyspark.sql import functions as F
        from src.processing.common_transforms import (
            apply_sink_filter,
            parse_raw_wikimedia_text_lines,
            pivot_page_hourly_views,
        )

        lines = [
            ("en Main_Page 50000 0",),
            ("en Special:Search 9000 0",),
            ("en C++ 150 0",),
            ("en 100%_Malformed%ZZ 120 0",),
            ("vi B%C3%A3o_Yagi_(2024) 7 0",),
            ("vi.m Bão_Yagi_(2024) 5 0",),
            ("de Berlin 9999 0",),
            ("en Tiny_Page 50 0",),
        ]
        raw_df = self.spark.createDataFrame(lines, ["value"])
        silver = parse_raw_wikimedia_text_lines(raw_df, F.to_timestamp(F.lit("2024-09-07 12:00:00")))
        pivoted = pivot_page_hourly_views(silver)
        filtered = {r["page_title"]: r for r in apply_sink_filter(pivoted).collect()}

        self.assertEqual(set(filtered.keys()), {"Bão_Yagi_(2024)", "C++", "100%_Malformed%ZZ"})
        row = filtered["Bão_Yagi_(2024)"]
        self.assertEqual(row["desktop_views"], 7)
        self.assertEqual(row["mobile_views"], 5)
        self.assertEqual(row["total_views"], 12)


if __name__ == "__main__":
    unittest.main()
