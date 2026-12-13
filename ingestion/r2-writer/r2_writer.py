"""
CartflixAI R2 writer
--------------------
Reads events from the Kafka topics and, every few minutes, writes them to
Cloudflare R2 as gzip JSON-lines files (the Bronze landing zone).

Path in R2:
  raw/<topic>/dt=YYYY-MM-DD/hour=HH/part-<time>-<id>.jsonl.gz

Offsets are committed only after the file is safely written to R2
->  at-least-once delivery: no event is lost (an occasional duplicate is
possible; the Silver layer removes it by event_id).
"""

import gzip
import io
import json
import logging
import os
import signal
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone

import boto3
from botocore.config import Config
from confluent_kafka import Consumer, KafkaError, KafkaException

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("r2-writer")


def env(name, default=None, required=False):
    value = os.getenv(name, default)
    if required and not value:
        raise SystemExit(f"Missing required env var: {name}")
    return value


BOOTSTRAP = env("KAFKA_BOOTSTRAP", "localhost:9092")
TOPICS = [t.strip() for t in env("KAFKA_TOPICS", "", required=True).split(",") if t.strip()]
GROUP_ID = env("KAFKA_GROUP_ID", "cartflix-r2-writer")
FLUSH_SECONDS = int(env("FLUSH_SECONDS", "300"))
FLUSH_MAX_EVENTS = int(env("FLUSH_MAX_EVENTS", "20000"))

R2_ENDPOINT = env("R2_ENDPOINT", required=True)
R2_BUCKET = env("R2_BUCKET", required=True)
R2_PREFIX = env("R2_PREFIX", "raw").strip("/")

s3 = boto3.client(
    "s3",
    endpoint_url=R2_ENDPOINT,
    aws_access_key_id=env("R2_ACCESS_KEY_ID", required=True),
    aws_secret_access_key=env("R2_SECRET_ACCESS_KEY", required=True),
    region_name="auto",
    # Newer boto3 sends extra checksum headers that R2 does not accept
    config=Config(request_checksum_calculation="when_required",
                  response_checksum_validation="when_required",
                  retries={"max_attempts": 5, "mode": "standard"}),
)

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",   # new group: read from the beginning
    "enable.auto.commit": False,       # we commit offsets ourselves (after the upload)
})

running = True


def stop(signum, _frame):
    global running
    log.info("Signal %s mila, band ho raha hoon (pehle bacha data likhunga)", signum)
    running = False


signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)


def partition_of(raw: bytes):
    """Event ki date/hour (event_time se). Ghalat JSON ho toh None."""
    try:
        event = json.loads(raw)
        ts = event.get("event_time")
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00")) if ts else datetime.now(timezone.utc)
        dt = dt.astimezone(timezone.utc)
        return dt.strftime("%Y-%m-%d"), dt.strftime("%H")
    except Exception:
        return None


def upload(topic: str, dt: str, hour: str, lines: list) -> str:
    short = topic.split(".")[-1]
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    if dt == "_invalid":
        key = f"{R2_PREFIX}/_invalid/{short}/part-{stamp}-{uuid.uuid4().hex[:8]}.jsonl.gz"
    else:
        key = f"{R2_PREFIX}/{short}/dt={dt}/hour={hour}/part-{stamp}-{uuid.uuid4().hex[:8]}.jsonl.gz"

    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        for line in lines:
            gz.write(line.rstrip(b"\n") + b"\n")
    s3.put_object(Bucket=R2_BUCKET, Key=key, Body=buf.getvalue(),
                  ContentType="application/x-ndjson", ContentEncoding="gzip")
    return key


def flush(buffers: dict) -> int:
    total = 0
    for (topic, dt, hour), lines in buffers.items():
        key = upload(topic, dt, hour, lines)
        total += len(lines)
        log.info("Likha %6d events -> %s", len(lines), key)
    if total:
        consumer.commit(asynchronous=False)   # ab bookmark aage
    return total


def main():
    log.info("Shuru: bootstrap=%s topics=%s bucket=%s", BOOTSTRAP, TOPICS, R2_BUCKET)
    consumer.subscribe(TOPICS)

    buffers = defaultdict(list)
    count = 0
    last_flush = time.time()

    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        log.error("Kafka error: %s", msg.error())
                else:
                    part = partition_of(msg.value())
                    dt, hour = part if part else ("_invalid", "")
                    buffers[(msg.topic(), dt, hour)].append(msg.value())
                    count += 1

            if count and (count >= FLUSH_MAX_EVENTS or time.time() - last_flush >= FLUSH_SECONDS):
                flush(buffers)
                buffers.clear()
                count = 0
                last_flush = time.time()
            elif not count:
                last_flush = time.time()
    except KafkaException as e:
        log.exception("Kafka band ho gaya: %s", e)
    finally:
        if count:
            try:
                flush(buffers)
            except Exception:
                log.exception("Final flush failed. Offsets not committed; these events will be re-read on restart")
        consumer.close()
        log.info("Band.")


if __name__ == "__main__":
    main()
