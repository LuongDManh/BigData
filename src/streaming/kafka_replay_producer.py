#!/usr/bin/env python3
"""
High-Throughput Multi-Process Kafka Replay Producer (aligned with implementation_plan.md v5).
Supports ALL 4 modes:
  1. --prepare-lz4-buffer: Pre-extracts filtered en+vi records for 24h peak day (2024-09-07 Yagi,
     ~0.9 GB LZ4 on /data/replay) so Exp 4 & Live Demo never bottleneck on Gzip decompression.
  2. Default / LZ4 Buffer Replay: Replays sharded LZ4 TSV files using N worker processes.
  3. --from-s3-bronze --start-hour ... --end-hour ...: Streams directly from s3://bronze for
     multi-day replay (e.g., 2024-09-07..2024-09-15 at 30x-180x).
  4. --inject-late-data: Stretch Exp 6 — injects lagged events (1h inside & 4h outside watermark).
"""

from __future__ import annotations

import argparse
import datetime as dt
import gzip
import logging
import multiprocessing as mp
import os
import sys
import time
import zlib
from pathlib import Path
from typing import Tuple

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


def partition_for_key(lang_b: bytes, title_b: bytes) -> int:
    return zlib.crc32(lang_b + b":" + title_b) % NUM_PARTITIONS


def prepare_lz4_buffer(bucket: str, date_str: str, out_dir: Path, workers: int) -> None:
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
                    handles[total_rows % workers].write(
                        f"{event_hour}\t{domain}\t{title}\t{views}\t{lang}\n".encode("utf-8")
                    )
                    total_rows += 1
    finally:
        for h in handles:
            h.close()

    total_mb = sum(p.stat().st_size for p in shard_paths) / (1024 * 1024)
    logger.info("Prepared %d filtered en+vi rows across %d LZ4 shards (total %.1f MB).", total_rows, workers, total_mb)


def replay_from_s3_bronze(
    bucket: str,
    start_hour: str,
    end_hour: str,
    bootstrap_servers: str,
    topic: str,
    speedup: float,
) -> None:
    """Streams hourly .gz dumps directly from s3://bronze into Kafka across multi-day ranges."""
    from confluent_kafka import Producer

    s3 = make_s3_client()
    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "compression.type": "lz4",
            "linger.ms": 20,
            "batch.size": 262144,
            "acks": "1",
        }
    )

    cur = dt.datetime.strptime(start_hour, "%Y-%m-%d %H:%M:%S").replace(tzinfo=dt.timezone.utc)
    end = dt.datetime.strptime(end_hour, "%Y-%m-%d %H:%M:%S").replace(tzinfo=dt.timezone.utc)
    total_sent = 0
    t_all = time.perf_counter()

    while cur <= end:
        t_h0 = time.perf_counter()
        event_hour = cur.strftime("%Y-%m-%d %H:00:00")
        fname = f"pageviews-{cur:%Y%m%d}-{cur:%H}0000.gz"
        s3_key = f"pageviews/year={cur:%Y}/month={cur:%m}/day={cur:%d}/{fname}"
        logger.info("Replaying directly from s3://%s/%s (speedup=%s)...", bucket, s3_key, speedup)

        obj = s3.get_object(Bucket=bucket, Key=s3_key)
        with gzip.GzipFile(fileobj=obj["Body"], mode="rb") as gz:
            for raw_line in gz:
                parts = raw_line.decode("utf-8", errors="replace").split(" ")
                if len(parts) < 3 or parts[0] not in TARGET_DOMAINS:
                    continue
                domain, title, views = parts[0], parts[1], parts[2]
                lang_b = b"en" if domain.startswith("en") else b"vi"
                payload = f"{event_hour}\t{domain}\t{title}\t{views}".encode("utf-8")
                part = partition_for_key(lang_b, title.encode("utf-8"))
                while True:
                    try:
                        producer.produce(topic, value=payload, partition=part)
                        break
                    except BufferError:
                        producer.poll(0.05)
                total_sent += 1
                if total_sent % 50000 == 0:
                    producer.poll(0)

        producer.flush(30)
        if speedup > 0:
            target_sec = 3600.0 / speedup
            elapsed = time.perf_counter() - t_h0
            if elapsed < target_sec:
                time.sleep(target_sec - elapsed)
        cur += dt.timedelta(hours=1)

    wall = time.perf_counter() - t_all
    logger.info("S3 Bronze replay complete: total_records=%d wall_sec=%.2f", total_sent, wall)


def _worker_replay_shard(
    shard_path: Path,
    bootstrap_servers: str,
    topic: str,
    speedup: float,
    bench_only: bool,
    hour_barrier: mp.synchronize.Barrier,
    result_queue: mp.Queue,
) -> None:
    from confluent_kafka import Producer

    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "compression.type": "lz4",
            "linger.ms": 20,
            "batch.size": 262144,
            "queue.buffering.max.messages": 500000,
            "queue.buffering.max.kbytes": 262144,
            "acks": "1",
        }
    )
    sent = 0
    t0 = time.perf_counter()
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
            payload = line[:tab_last]
            lang_b = line[tab_last + 1 :]

            if current_hour is None:
                current_hour = event_hour
                hour_start_wall = time.perf_counter()
            elif event_hour != current_hour:
                # Barrier across all shards at every hour boundary prevents inter-shard
                # event-time skew from exceeding Spark's 2-hour watermark (guarantees diff == 0).
                producer.flush(30)
                hour_barrier.wait()
                if speedup > 0 and not bench_only:
                    target_sec = 3600.0 / speedup
                    elapsed = time.perf_counter() - hour_start_wall
                    if elapsed < target_sec:
                        time.sleep(target_sec - elapsed)
                current_hour = event_hour
                hour_start_wall = time.perf_counter()

            cols = payload.split(b"\t")
            title_b = cols[2] if len(cols) >= 3 else payload
            part = partition_for_key(lang_b, title_b)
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
    hour_barrier.wait()
    result_queue.put((sent, time.perf_counter() - t0))


def inject_late_events(bootstrap_servers: str, topic: str, reference_hour: str) -> None:
    from confluent_kafka import Producer

    ref = dt.datetime.strptime(reference_hour, "%Y-%m-%d %H:%M:%S").replace(tzinfo=dt.timezone.utc)
    in_wm = (ref - dt.timedelta(hours=1)).strftime("%Y-%m-%d %H:00:00")
    out_wm = (ref - dt.timedelta(hours=4)).strftime("%Y-%m-%d %H:00:00")

    producer = Producer({"bootstrap.servers": bootstrap_servers, "acks": "all"})
    for payload, title in [
        (f"{in_wm}\ten\tBDSP_LateData_WithinWatermark_Test\t1234", b"BDSP_LateData_WithinWatermark_Test"),
        (f"{out_wm}\ten\tBDSP_LateData_OutsideWatermark_Test\t9876", b"BDSP_LateData_OutsideWatermark_Test"),
    ]:
        part = partition_for_key(b"en", title)
        producer.produce(topic, value=payload.encode("utf-8"), partition=part)
        logger.info("Injected late event: %s", payload)
    producer.flush(15)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="High-throughput Multi-Process Kafka Replay Producer.")
    p.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"))
    p.add_argument("--topic", default="wikimedia.pageviews.raw")
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--speedup", type=float, default=180.0, help="Replay speedup factor (0 = max throughput)")
    p.add_argument("--bench-only", action="store_true")
    p.add_argument("--prepare-lz4-buffer", action="store_true")
    p.add_argument("--from-s3-bronze", action="store_true", help="Stream multi-day replay directly from s3://bronze")
    p.add_argument("--start-hour", default="2024-09-07 00:00:00", help="Start UTC hour for --from-s3-bronze")
    p.add_argument("--end-hour", default="2024-09-15 23:00:00", help="End UTC hour for --from-s3-bronze")
    p.add_argument("--date", default="2024-09-07", help="Date YYYY-MM-DD for LZ4 buffer")
    p.add_argument("--bucket", default=os.getenv("BRONZE_BUCKET", "bronze"))
    p.add_argument("--buffer-dir", type=Path, default=Path("/data/replay"))
    p.add_argument("--inject-late-data", metavar="REF_HOUR")
    return p.parse_args()


def main() -> int:
    args = parse_args()

    if args.prepare_lz4_buffer:
        prepare_lz4_buffer(args.bucket, args.date, args.buffer_dir, args.workers)
        return 0
    if args.inject_late_data:
        inject_late_events(args.bootstrap_servers, args.topic, args.inject_late_data)
        return 0
    if args.from_s3_bronze:
        replay_from_s3_bronze(args.bucket, args.start_hour, args.end_hour, args.bootstrap_servers, args.topic, args.speedup)
        return 0

    shards = sorted(args.buffer_dir.glob(f"replay_{args.date}_shard*.tsv.lz4"))
    if not shards:
        logger.error("No LZ4 shards found in %s for date %s. Run --prepare-lz4-buffer first.", args.buffer_dir, args.date)
        return 1

    t_wall0 = time.perf_counter()
    hour_barrier = mp.Barrier(len(shards))
    result_queue: mp.Queue = mp.Queue()
    procs = [
        mp.Process(
            target=_worker_replay_shard,
            args=(s, args.bootstrap_servers, args.topic, args.speedup, args.bench_only, hour_barrier, result_queue),
        )
        for s in shards
    ]
    for proc in procs:
        proc.start()
    for proc in procs:
        proc.join()

    results = [result_queue.get() for _ in shards]
    wall_s = time.perf_counter() - t_wall0
    total_sent = sum(r[0] for r in results)
    logger.info("Replay finished: total_records=%d wall_sec=%.2f rate=%.0f rec/s", total_sent, wall_s, total_sent / max(wall_s, 1e-6))
    return 0


if __name__ == "__main__":
    sys.exit(main())
