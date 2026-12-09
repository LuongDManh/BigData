#!/usr/bin/env python3
"""
High-Throughput Multi-Process Kafka Replay Producer (aligned with implementation_plan.md v5).
Designed to run on vm-2 (offloaded from vm-1) using librdkafka C client (`confluent-kafka`)
with compact TSV payloads + LZ4 compression across 8 Kafka partitions.

Modes:
  1. --prepare-lz4-buffer: Pre-extracts filtered en+vi records for 24h peak day (e.g., 2024-09-07 Yagi,
     ~0.9 GB LZ4 on /data/replay) so Exp 4 & Live Demo never bottleneck on Gzip decompression.
  2. --from-lz4-buffer: Replays pre-staged LZ4 TSV buffer using N worker processes at configurable
     --speedup (30, 90, 180, 360, or 0 for max-throughput).
  3. --from-s3-bronze: Streams directly from s3://bronze for multi-day replay.
  4. --inject-late-data: Stretch Exp 6 — injects lagged events (1h inside watermark & 4h outside watermark).
"""

from __future__ import annotations

import argparse
import datetime as dt
import gzip
import hashlib
import logging
import multiprocessing as mp
import os
import sys
import time
import zlib
from pathlib import Path
from typing import Iterable, List, Tuple

import boto3
import lz4.frame
from botocore.config import Config as BotoConfig

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("kafka_replay_producer")

TARGET_DOMAINS = {"en", "en.m", "vi", "vi.m"}
NUM_PARTITIONS = 8


def make_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://127.0.0.1:8333"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", ""),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", ""),
        region_name="us-east-1",
        config=BotoConfig(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def partition_for_key(lang: str, page_title: str) -> int:
    h = hashlib.md5(f"{lang}:{page_title}".encode("utf-8")).digest()
    return int.from_bytes(h[:4], "little") % NUM_PARTITIONS


def prepare_lz4_buffer(bucket: str, date_str: str, out_dir: Path, workers: int) -> None:
    """Downloads 24 hourly .gz files for date_str from s3://bronze and splits into N sharded LZ4 TSV files."""
    out_dir.mkdir(parents=True, exist_ok=True)
    s3 = make_s3_client()
    day = dt.datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc)

    shard_paths = [out_dir / f"replay_{date_str}_shard{i}.tsv.lz4" for i in range(workers)]
    handles = [lz4.frame.open(p, mode="wb", compression_level=1) for p in shard_paths]

    total_rows = 0
    try:
        for hour in range(24):
            ts = day.replace(hour=hour)
            event_hour = ts.strftime("%Y-%m-%d %H:00:00")
            fname = f"pageviews-{ts:%Y%m%d}-{ts:%H}0000.gz"
            s3_key = f"pageviews/year={ts:%Y}/month={ts:%m}/day={ts:%d}/{fname}"
            logger.info("Staging %s -> %d LZ4 shards...", s3_key, workers)

            obj = s3.get_object(Bucket=bucket, Key=s3_key)
            with gzip.GzipFile(fileobj=obj["Body"], mode="rb") as gz:
                for raw_line in gz:
                    parts = raw_line.decode("utf-8", errors="replace").split(" ")
                    if len(parts) < 3 or parts[0] not in TARGET_DOMAINS:
                        continue
                    domain, title, views = parts[0], parts[1], parts[2]
                    lang = "en" if domain.startswith("en") else "vi"
                    shard_idx = total_rows % workers
                    handles[shard_idx].write(f"{event_hour}\t{domain}\t{title}\t{views}\t{lang}\n".encode("utf-8"))
                    total_rows += 1
    finally:
        for h in handles:
            h.close()

    total_mb = sum(p.stat().st_size for p in shard_paths) / (1024 * 1024)
    logger.info("Prepared %d filtered en+vi rows across %d LZ4 shards (total %.1f MB).", total_rows, workers, total_mb)


def _worker_replay_shard(
    shard_path: Path,
    bootstrap_servers: str,
    topic: str,
    speedup: float,
    bench_only: bool,
) -> Tuple[int, float]:
    from confluent_kafka import Producer  # imported in worker process

    conf = {
        "bootstrap.servers": bootstrap_servers,
        "compression.type": "lz4",
        "linger.ms": 20,
        "batch.size": 262144,
        "queue.buffering.max.messages": 500000,
        "queue.buffering.max.kbytes": 262144,
        "acks": "1",
    }
    producer = Producer(conf)
    sent = 0
    t0 = time.perf_counter()

    # Target per-shard rate when speedup > 0:
    # 1 simulated hour (~2.85M rows total / N shards) should take (3600 / speedup) seconds.
    current_hour = None
    hour_start_wall = t0

    with lz4.frame.open(shard_path, mode="rb") as f:
        for raw in f:
            line = raw.rstrip(b"\n")
            tab1 = line.find(b"\t")
            tab_last = line.rfind(b"\t")
            if tab1 == -1 or tab_last == -1:
                continue
            event_hour = line[:tab1]
            payload = line[:tab_last]  # event_hour\tdomain\ttitle\tviews
            lang_b = line[tab_last + 1 :]

            if speedup > 0 and not bench_only:
                if current_hour is None:
                    current_hour = event_hour
                    hour_start_wall = time.perf_counter()
                elif event_hour != current_hour:
                    target_sec = 3600.0 / speedup
                    elapsed = time.perf_counter() - hour_start_wall
                    if elapsed < target_sec:
                        time.sleep(target_sec - elapsed)
                    current_hour = event_hour
                    hour_start_wall = time.perf_counter()

            # Fast deterministic C-speed CRC32 partition key on (lang, page_title)
            # Ensures desktop & mobile views of the same page land on the same Kafka partition
            cols = payload.split(b"\t")
            title_b = cols[2] if len(cols) >= 3 else payload
            part = zlib.crc32(lang_b + b":" + title_b) % NUM_PARTITIONS
            while True:
                try:
                    producer.produce(topic, value=payload, partition=part)
                    break
                except BufferError:
                    producer.poll(0.05)

            sent += 1
            if sent % 50000 == 0:
                producer.poll(0)

    producer.flush(60)
    elapsed_total = time.perf_counter() - t0
    return sent, elapsed_total


def inject_late_events(bootstrap_servers: str, topic: str, reference_hour: str) -> None:
    """Exp 6 (Stretch): Injects controlled late events 1h inside watermark (2h) and 4h outside watermark."""
    from confluent_kafka import Producer

    ref = dt.datetime.strptime(reference_hour, "%Y-%m-%d %H:%M:%S").replace(tzinfo=dt.timezone.utc)
    in_wm = (ref - dt.timedelta(hours=1)).strftime("%Y-%m-%d %H:00:00")
    out_wm = (ref - dt.timedelta(hours=4)).strftime("%Y-%m-%d %H:00:00")

    producer = Producer({"bootstrap.servers": bootstrap_servers, "acks": "all"})
    test_records = [
        (f"{in_wm}\ten\tBDSP_LateData_WithinWatermark_Test\t1234", "en"),
        (f"{out_wm}\ten\tBDSP_LateData_OutsideWatermark_Test\t9876", "en"),
    ]
    for payload, lang in test_records:
        part = partition_for_key(lang, payload)
        producer.produce(topic, value=payload.encode("utf-8"), partition=part)
        logger.info("Injected late event: %s", payload)
    producer.flush(15)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="High-throughput Multi-Process Kafka Replay Producer.")
    p.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"))
    p.add_argument("--topic", default="wikimedia.pageviews.raw")
    p.add_argument("--workers", type=int, default=4, help="Parallel producer worker processes")
    p.add_argument("--speedup", type=float, default=180.0, help="Replay speedup factor (0 = max throughput)")
    p.add_argument("--bench-only", action="store_true", help="Disable pacing to measure raw producer ceiling (W7)")
    p.add_argument("--prepare-lz4-buffer", action="store_true", help="Pre-stage 24h from s3://bronze into LZ4 shards")
    p.add_argument("--date", default="2024-09-07", help="Date YYYY-MM-DD for LZ4 buffer preparation")
    p.add_argument("--bucket", default=os.getenv("BRONZE_BUCKET", "bronze"))
    p.add_argument("--buffer-dir", type=Path, default=Path("/data/replay"))
    p.add_argument("--inject-late-data", metavar="REF_HOUR", help="Inject Exp 6 late events relative to 'YYYY-MM-DD HH:00:00'")
    return p.parse_args()


def main() -> int:
    args = parse_args()

    if args.prepare_lz4_buffer:
        prepare_lz4_buffer(args.bucket, args.date, args.buffer_dir, args.workers)
        return 0

    if args.inject_late_data:
        inject_late_events(args.bootstrap_servers, args.topic, args.inject_late_data)
        return 0

    shards = sorted(args.buffer_dir.glob(f"replay_{args.date}_shard*.tsv.lz4"))
    if not shards:
        logger.error("No LZ4 shards found in %s for date %s. Run --prepare-lz4-buffer first.", args.buffer_dir, args.date)
        return 1

    logger.info(
        "Starting %d-process Kafka replay from %d shards (speedup=%s, bench_only=%s) -> %s [%s]",
        len(shards),
        len(shards),
        args.speedup,
        args.bench_only,
        args.bootstrap_servers,
        args.topic,
    )
    t_wall0 = time.perf_counter()
    with mp.Pool(processes=len(shards)) as pool:
        results = pool.starmap(
            _worker_replay_shard,
            [(s, args.bootstrap_servers, args.topic, args.speedup, args.bench_only) for s in shards],
        )

    wall_s = time.perf_counter() - t_wall0
    total_sent = sum(r[0] for r in results)
    rate = total_sent / wall_s if wall_s > 0 else 0.0
    logger.info("Replay finished: total_records=%d wall_sec=%.2f aggregate_rate=%.0f records/s", total_sent, wall_s, rate)
    return 0


if __name__ == "__main__":
    sys.exit(main())
