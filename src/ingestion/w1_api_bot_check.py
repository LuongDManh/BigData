#!/usr/bin/env python3
"""
Week 1 Gate 3: Empirical Bot/Agent Verification against Wikimedia REST Pageviews API.
Compares daily pageview totals summed from 24 downloaded hourly dump files (`pageviews-YYYYMMDD-*.gz`)
against Wikimedia's official REST Pageviews API across `agent=user`, `agent=automated`, and `agent=all-agents`
for 20 sample articles (English + Vietnamese).
"""

from __future__ import annotations

import argparse
import csv
import gzip
import logging
import urllib.parse
from collections import defaultdict
from pathlib import Path
from typing import Dict, List, Tuple

import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("w1_api_bot_check")

USER_AGENT = "HUST-BDSP-WikipediaObservatory/1.0 (https://soict.hust.edu.vn; academic-project)"

DEFAULT_SAMPLE_PAGES: List[Tuple[str, str]] = [
    ("en", "Main_Page"),
    ("en", "Typhoon_Yagi"),
    ("en", "CrowdStrike"),
    ("en", "2024_Summer_Olympics"),
    ("en", "Donald_Trump"),
    ("en", "Vietnam"),
    ("en", "Python_(programming_language)"),
    ("en", "Apache_Spark"),
    ("en", "Taylor_Swift"),
    ("en", "Premier_League"),
    ("vi", "Trang_Chính"),
    ("vi", "Bão_Yagi_(2024)"),
    ("vi", "Nguyễn_Phú_Trọng"),
    ("vi", "Thế_vận_hội_Mùa_hè_2024"),
    ("vi", "Việt_Nam"),
    ("vi", "Hà_Nội"),
    ("vi", "Thành_phố_Hồ_Chí_Minh"),
    ("vi", "Trí_tuệ_nhân_tạo"),
    ("vi", "Đại_học_Bách_khoa_Hà_Nội"),
    ("vi", "Bóng_đá"),
]


def sum_dump_views(dump_dir: Path, date_str: str, targets: List[Tuple[str, str]]) -> Dict[Tuple[str, str], int]:
    yyyymmdd = date_str.replace("-", "")
    files = sorted(dump_dir.glob(f"pageviews-{yyyymmdd}-*0000.gz"))
    if not files:
        raise FileNotFoundError(f"No hourly dump files found for {date_str} in {dump_dir}")
    logger.info("Scanning %d hourly dump files for %s...", len(files), date_str)

    target_set = set(targets)
    totals: Dict[Tuple[str, str], int] = defaultdict(int)
    for fp in files:
        with gzip.open(fp, "rt", encoding="utf-8", errors="replace") as f:
            for line in f:
                parts = line.split(" ")
                if len(parts) < 3:
                    continue
                domain = parts[0]
                if domain in ("en", "en.m"):
                    lang = "en"
                elif domain in ("vi", "vi.m"):
                    lang = "vi"
                else:
                    continue
                title = urllib.parse.unquote(parts[1]).replace(" ", "_")
                key = (lang, title)
                if key in target_set:
                    try:
                        totals[key] += int(parts[2])
                    except ValueError:
                        pass
    return totals


def fetch_api_views(lang: str, title: str, date_str: str, agent: str, session: requests.Session) -> int:
    yyyymmdd = date_str.replace("-", "")
    encoded_title = urllib.parse.quote(title, safe="")
    url = (
        f"https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/"
        f"{lang}.wikipedia/all-access/{agent}/{encoded_title}/daily/{yyyymmdd}/{yyyymmdd}"
    )
    resp = session.get(url, timeout=30)
    if resp.status_code == 404:
        return 0
    resp.raise_for_status()
    items = resp.json().get("items", [])
    return sum(int(i.get("views", 0)) for i in items)


def main() -> int:
    p = argparse.ArgumentParser(description="Compare Wikimedia hourly dump totals vs REST API agent breakdown.")
    p.add_argument("--dump-dir", type=Path, required=True, help="Local directory containing 24 hourly .gz files")
    p.add_argument("--date", required=True, help="Target date YYYY-MM-DD (e.g., 2024-09-07)")
    p.add_argument("--out-csv", type=Path, default=Path("w1_api_bot_comparison.csv"))
    args = p.parse_args()

    dump_totals = sum_dump_views(args.dump_dir, args.date, DEFAULT_SAMPLE_PAGES)
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})

    rows = []
    for lang, title in DEFAULT_SAMPLE_PAGES:
        dump_v = dump_totals.get((lang, title), 0)
        api_user = fetch_api_views(lang, title, args.date, "user", session)
        api_auto = fetch_api_views(lang, title, args.date, "automated", session)
        api_all = fetch_api_views(lang, title, args.date, "all-agents", session)
        ratio_vs_user = round(dump_v / api_user, 4) if api_user > 0 else 0.0
        rows.append(
            {
                "date": args.date,
                "lang": lang,
                "page_title": title,
                "dump_views": dump_v,
                "api_user": api_user,
                "api_automated": api_auto,
                "api_all_agents": api_all,
                "ratio_dump_to_api_user": ratio_vs_user,
            }
        )

    with args.out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    logger.info("Saved empirical comparison to %s", args.out_csv)
    for r in rows:
        print(
            f"{r['lang']:2s} | {r['page_title']:30s} | dump={r['dump_views']:9d} | "
            f"user={r['api_user']:9d} | auto={r['api_automated']:7d} | all={r['api_all_agents']:9d} | "
            f"dump/user={r['ratio_dump_to_api_user']:.3f}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
