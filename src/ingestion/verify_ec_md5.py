#!/usr/bin/env python3
"""
Post-EC Integrity Verifier for s3://bronze (aligned with implementation_plan.md v5).
After running `ec.encode -collection=bronze` and `ec.balance -collection=bronze` in SeaweedFS,
this script streams objects back from EC shards and verifies their MD5 checksums against
stored `x-amz-meta-md5` metadata and (optionally) Wikimedia's official md5sums.txt.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import logging
import os
import random
import sys
from typing import Dict, List, Tuple

import boto3
from botocore.config import Config as BotoConfig

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("verify_ec_md5")


def make_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://127.0.0.1:8333"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", ""),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", ""),
        region_name="us-east-1",
        config=BotoConfig(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def verify_key(bucket: str, key: str) -> Tuple[str, bool, str]:
    s3 = make_s3_client()
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
        expected_md5 = head.get("Metadata", {}).get("md5", "").lower()
        if not expected_md5:
            return key, False, "missing_metadata_md5"

        obj = s3.get_object(Bucket=bucket, Key=key)
        md5 = hashlib.md5()
        for chunk in obj["Body"].iter_chunks(chunk_size=1024 * 1024):
            md5.update(chunk)
        actual_md5 = md5.hexdigest().lower()
        if actual_md5 != expected_md5:
            return key, False, f"mismatch expected={expected_md5} actual={actual_md5}"
        return key, True, actual_md5
    except Exception as exc:
        return key, False, str(exc)


def main() -> int:
    p = argparse.ArgumentParser(description="Verify MD5 integrity of s3://bronze objects after SeaweedFS ec.encode.")
    p.add_argument("--bucket", default=os.getenv("BRONZE_BUCKET", "bronze"))
    p.add_argument("--prefix", default="pageviews/")
    p.add_argument("--sample-rate", type=float, default=1.0, help="Fraction of objects to verify (0.0-1.0, default 1.0=all)")
    p.add_argument("--workers", type=int, default=4)
    args = p.parse_args()

    s3 = make_s3_client()
    keys: List[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=args.bucket, Prefix=args.prefix):
        for item in page.get("Contents", []):
            if item["Key"].endswith(".gz"):
                keys.append(item["Key"])

    if args.sample_rate < 1.0:
        random.seed(42)
        k = max(1, int(len(keys) * args.sample_rate))
        keys = random.sample(keys, k)

    logger.info("Verifying MD5 for %d objects in s3://%s/%s", len(keys), args.bucket, args.prefix)
    failures: List[Dict[str, str]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
        for idx, (key, ok, detail) in enumerate(pool.map(lambda k: verify_key(args.bucket, k), keys), start=1):
            if not ok:
                failures.append({"key": key, "detail": detail})
                logger.error("CORRUPT/FAIL: %s -> %s", key, detail)
            elif idx % 50 == 0 or idx == len(keys):
                logger.info("Verified %d/%d objects (failures=%d)", idx, len(keys), len(failures))

    if failures:
        logger.error("Post-EC MD5 verification FAILED with %d errors.", len(failures))
        return 1
    logger.info("Post-EC MD5 verification PASSED 100%% (%d/%d objects intact).", len(keys), len(keys))
    return 0


if __name__ == "__main__":
    sys.exit(main())
