#!/usr/bin/env python3
"""
Wikimedia Hourly Pageviews Downloader -> SeaweedFS S3 (s3://bronze)
Aligned with implementation_plan.md v5:
- Isolated `bronze` bucket (collection=bronze, rep=000 -> later sealed to 10+4 EC)
- Verifies official monthly Wikimedia md5sums.txt before upload
- Idempotent (skips objects already uploaded with matching MD5 metadata)
- Supports W1 1-day test, W4 31-day MVP (2024-08-16..2024-09-15), and W8 backfill (2024-06-17..2024-08-15)
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import hashlib
import json
import logging
import os
import sys
import tempfile
import time
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

import boto3
import requests
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("wikimedia_downloader")

WIKIMEDIA_BASE = "https://dumps.wikimedia.org/other/pageviews"
USER_AGENT = "HUST-BDSP-WikipediaObservatory/1.0 (https://soict.hust.edu.vn; academic-project)"
TARGET_BUCKET = os.getenv("BRONZE_BUCKET", "bronze")


def make_s3_client():
    endpoint = os.getenv("S3_ENDPOINT", "http://127.0.0.1:8333")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", ""),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", ""),
        region_name="us-east-1",
        config=BotoConfig(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5, "mode": "standard"},
        ),
    )


def iter_hours(start_date: str, end_date: str) -> Iterable[dt.datetime]:
    cur = dt.datetime.strptime(start_date, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc)
    end = dt.datetime.strptime(end_date, "%Y-%m-%d").replace(
        hour=23, tzinfo=dt.timezone.utc
    )
    while cur <= end:
        yield cur
        cur += dt.timedelta(hours=1)


def fetch_monthly_md5sums(year: int, month: int, session: requests.Session) -> Dict[str, str]:
    url = f"{WIKIMEDIA_BASE}/{year}/{year}-{month:02d}/md5sums.txt"
    logger.info("Fetching official MD5 manifest: %s", url)
    resp = session.get(url, timeout=60)
    resp.raise_for_status()
    checksums: Dict[str, str] = {}
    for line in resp.text.splitlines():
        parts = line.strip().split()
        if len(parts) == 2:
            checksums[parts[1]] = parts[0].lower()
    return checksums


def build_url_and_key(ts: dt.datetime) -> Tuple[str, str, str]:
    fname = f"pageviews-{ts:%Y%m%d}-{ts:%H}0000.gz"
    url = f"{WIKIMEDIA_BASE}/{ts:%Y}/{ts:%Y-%m}/{fname}"
    s3_key = f"pageviews/year={ts:%Y}/month={ts:%m}/day={ts:%d}/{fname}"
    return fname, url, s3_key


def s3_object_matches_md5(s3, bucket: str, key: str, expected_md5: Optional[str]) -> bool:
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
    except ClientError:
        return False
    stored_md5 = head.get("Metadata", {}).get("md5", "").lower()
    if expected_md5 and stored_md5:
        return stored_md5 == expected_md5.lower()
    return head.get("ContentLength", 0) > 0


def download_and_upload_one(
    ts: dt.datetime,
    expected_md5: Optional[str],
    bucket: str,
    local_only_dir: Optional[Path],
    max_retries: int = 4,
) -> Dict[str, object]:
    fname, url, s3_key = build_url_and_key(ts)
    s3 = None if local_only_dir else make_s3_client()

    if local_only_dir:
        dest_path = local_only_dir / fname
        if dest_path.exists() and expected_md5:
            h = hashlib.md5()
            with dest_path.open("rb") as f:
                for chunk in iter(lambda: f.read(1024 * 1024), b""):
                    h.update(chunk)
            if h.hexdigest().lower() == expected_md5:
                return {"file": fname, "status": "skipped_local", "bytes": dest_path.stat().st_size, "md5": expected_md5}
    else:
        if s3_object_matches_md5(s3, bucket, s3_key, expected_md5):
            return {"file": fname, "status": "skipped_s3", "s3_key": s3_key, "md5": expected_md5}

    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})

    for attempt in range(1, max_retries + 1):
        tmp_path = None
        try:
            with session.get(url, stream=True, timeout=120) as resp:
                resp.raise_for_status()
                md5 = hashlib.md5()
                total_bytes = 0
                with tempfile.NamedTemporaryFile(delete=False) as tmp:
                    tmp_path = Path(tmp.name)
                    for chunk in resp.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            tmp.write(chunk)
                            md5.update(chunk)
                            total_bytes += len(chunk)

            actual_md5 = md5.hexdigest().lower()
            if expected_md5 and actual_md5 != expected_md5:
                raise ValueError(f"MD5 mismatch for {fname}: expected={expected_md5}, actual={actual_md5}")

            if local_only_dir:
                local_only_dir.mkdir(parents=True, exist_ok=True)
                final_path = local_only_dir / fname
                tmp_path.replace(final_path)
                tmp_path = None
                return {"file": fname, "status": "downloaded_local", "bytes": total_bytes, "md5": actual_md5}

            s3.upload_file(
                str(tmp_path),
                bucket,
                s3_key,
                ExtraArgs={"Metadata": {"md5": actual_md5, "source": "wikimedia-pageviews"}},
            )
            return {
                "file": fname,
                "status": "uploaded_s3",
                "s3_key": s3_key,
                "bytes": total_bytes,
                "md5": actual_md5,
                "uploaded_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            }
        except Exception as exc:
            wait_s = min(60, 2 ** attempt)
            logger.warning("Attempt %d/%d failed for %s: %s (retry in %ds)", attempt, max_retries, fname, exc, wait_s)
            if attempt == max_retries:
                return {"file": fname, "status": "failed", "error": str(exc)}
            time.sleep(wait_s)
        finally:
            if tmp_path and tmp_path.exists():
                tmp_path.unlink(missing_ok=True)

    return {"file": fname, "status": "failed", "error": "exhausted_retries"}


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Download Wikimedia hourly pageview dumps into s3://bronze.")
    p.add_argument("--start-date", required=True, help="Start date inclusive (YYYY-MM-DD)")
    p.add_argument("--end-date", required=True, help="End date inclusive (YYYY-MM-DD)")
    p.add_argument("--workers", type=int, default=2, help="Parallel workers per IP (keep <= 3 for Wikimedia limit)")
    p.add_argument("--num-shards", type=int, default=1, help="Total parallel VM IPs for sharded 1-year download (e.g. 6)")
    p.add_argument("--shard-index", type=int, default=0, help="0-based shard index for this VM (0 .. num_shards-1)")
    p.add_argument("--bucket", default=TARGET_BUCKET, help="Target S3 bucket (default: bronze)")
    p.add_argument("--local-only-dir", type=Path, default=None, help="Save locally instead of S3 (for W1 1-day test on vm-1)")
    p.add_argument("--audit-log", type=Path, default=Path("ingestion_audit.jsonl"), help="Output JSONL audit manifest")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    if not (0 <= args.shard_index < args.num_shards):
        raise ValueError(f"--shard-index ({args.shard_index}) must be in [0, {args.num_shards - 1}]")
    all_hours = list(iter_hours(args.start_date, args.end_date))
    hours = [h for idx, h in enumerate(all_hours) if idx % args.num_shards == args.shard_index]
    logger.info(
        "Scheduled %d/%d hourly files for shard %d/%d (%s -> %s, workers=%d)",
        len(hours),
        len(all_hours),
        args.shard_index,
        args.num_shards,
        args.start_date,
        args.end_date,
        args.workers,
    )

    months = sorted({(h.year, h.month) for h in hours})
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    md5_map: Dict[str, str] = {}
    for y, m in months:
        try:
            md5_map.update(fetch_monthly_md5sums(y, m, session))
        except Exception as exc:
            logger.warning("Could not fetch md5sums.txt for %04d-%02d: %s", y, m, exc)

    results: List[Dict[str, object]] = []
    failed = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {
            pool.submit(
                download_and_upload_one,
                ts,
                md5_map.get(f"pageviews-{ts:%Y%m%d}-{ts:%H}0000.gz"),
                args.bucket,
                args.local_only_dir,
            ): ts
            for ts in hours
        }
        for idx, fut in enumerate(concurrent.futures.as_completed(futures), start=1):
            res = fut.result()
            results.append(res)
            if res["status"] == "failed":
                failed += 1
                logger.error("FAILED: %s", res)
            elif idx % 24 == 0 or idx == len(hours):
                logger.info("Progress: %d/%d files processed (failed=%d)", idx, len(hours), failed)

    args.audit_log.parent.mkdir(parents=True, exist_ok=True)
    with args.audit_log.open("a", encoding="utf-8") as f:
        for row in results:
            f.write(json.dumps(row) + "\n")

    uploaded = sum(1 for r in results if str(r["status"]).startswith(("uploaded", "downloaded")))
    skipped = sum(1 for r in results if str(r["status"]).startswith("skipped"))
    logger.info("Done. uploaded=%d skipped=%d failed=%d audit=%s", uploaded, skipped, failed, args.audit_log)
    return 1 if failed > 0 else 0


if __name__ == "__main__":
    sys.exit(main())
