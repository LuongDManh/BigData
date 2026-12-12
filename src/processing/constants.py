"""
Single Source of Truth for pure-Python constants and deterministic helpers
shared across PySpark transforms, Batch/Streaming jobs, and Unit Tests (zero JVM dependency).
"""

from __future__ import annotations

import re

TARGET_DOMAINS = ["en", "en.m", "vi", "vi.m"]

# Deterministic stateless sink thresholds (v5):
# V_min (burst floor) = 5 x V_sink, guaranteeing 100% of burst-eligible rows enter ClickHouse.
V_SINK_EN = 100
V_SINK_VI = 10
V_MIN_EN = 500
V_MIN_VI = 50
D_MIN_EN = 1000
D_MIN_VI = 100

# Attention metric smoothing constants (Laplace smoothing + Cold-Start safety)
ALPHA_HOURLY = 5.0
BETA_GROWTH = 20.0
ALPHA_DAILY = 100.0

SYSTEM_PAGE_REGEX = (
    r"^(Main_Page|Trang_Chính|Search)$|"
    r"^(Special:|Đặc_biệt:|File:|Tập_tin:|Wikipedia:|Category:|Thể_loại:|"
    r"Portal:|Cổng_thông_tin:|Help:|Trợ_giúp:|Talk:|Thảo_luận:|User:|Thành_viên:)"
)

SYSTEM_PAGE_RE = re.compile(SYSTEM_PAGE_REGEX)


def make_version_ts(run_epoch_sec: int, batch_id: int) -> int:
    """Monotonic UInt64 version immune to batch_id=0 reset if checkpoint is wiped."""
    return (int(run_epoch_sec) << 20) + int(batch_id)


def min_recurring_active_hours(total_period_hours: int) -> int:
    """
    Scales the minimum active-hour floor for dense zero-filled ACF proportionally to dataset span
    (~2.73% of period hours, with a 48-hour minimum floor):
      - 76 days  (1,824 hours) -> 50 active hours
      - 366 days (8,784 hours) -> 240 active hours
    Prevents 1-year dense cross-join explosion while preserving all genuine daily/weekly periodic pages.
    """
    return max(48, int(round(0.0273224 * max(1, int(total_period_hours)))))


def passes_sink_predicate(lang: str, page_title: str, total_views: int) -> bool:
    """Pure-Python reference of deterministic SinkPredicate (`!is_system_page AND total_views >= V_sink`)."""
    if SYSTEM_PAGE_RE.match(page_title):
        return False
    return (lang == "en" and total_views >= V_SINK_EN) or (lang == "vi" and total_views >= V_SINK_VI)
