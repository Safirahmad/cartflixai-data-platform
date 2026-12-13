import gzip, io, json, logging, os
from datetime import datetime, timezone

import boto3
import pymysql
from botocore.config import Config

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("mysql-export")

TABLES = {
    "videos": "SELECT id, title, status, featured, views, created_at, updated_at, deleted_at FROM videos",
    "categories": "SELECT id, name, slug, status, show_on_homepage, sequence_order, created_at, updated_at, deleted_at FROM categories",
    "categories_with_videos": "SELECT id, cat_id, video_id, created_at, deleted_at FROM categories_with_videos",
    "tags": "SELECT id, name, slug, status, created_at, deleted_at FROM tags",
    "tags_with_videos": "SELECT id, tag_id, video_id, created_at, deleted_at FROM tags_with_videos",
    "users": "SELECT id, name, status, (email_verified_at IS NOT NULL) AS email_verified, created_at, updated_at, deleted_at FROM users",
    "roles": "SELECT id, name, guard_name FROM roles",
    "model_has_roles": "SELECT model_id, model_type, role_id FROM model_has_roles",
    "cartflix_plans": "SELECT id, name, level, price, billing_cycle, daily_video_limit, video_limit, ai_generations_per_month, max_video_length, resolution, has_ads, is_active, created_at, updated_at FROM cartflix_plans",
    "cartflix_subscriptions": "SELECT id, user_id, plan_id, plan_name, level, billing_cycle, amount, status, source, starts_at, ends_at, created_by, created_at, updated_at FROM cartflix_subscriptions",
    "cartflix_payments": "SELECT id, user_id, plan_id, plan_name, level, billing_cycle, amount, currency, gateway, gateway_env, status, paid_at, created_at, updated_at FROM cartflix_payments",
    "ai_generations": "SELECT id, user_id, style, `length`, shape, status, eta_seconds, LEFT(prompt, 300) AS prompt, LEFT(error, 200) AS error, created_at, completed_at, updated_at FROM ai_generations",
    "video_views": "SELECT id, user_id, video_id, country, created_at FROM video_views",
    "video_likes": "SELECT id, user_id, video_id, created_at, deleted_at FROM video_likes",
    "watchlists": "SELECT id, user_id, video_id, created_at, deleted_at FROM watchlists",
    "video_comments": "SELECT id, user_id, video_id, parent_id, status, created_at FROM video_comments",
    "cartflix_video_plays": "SELECT id, user_id, video_id, played_on, created_at FROM cartflix_video_plays",
}


def env(name, default=None):
    value = os.getenv(name, default)
    if value is None or value == "":
        raise SystemExit(f"Missing env var: {name}")
    return value


def main():
    snapshot = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    exported_at = datetime.now(timezone.utc).isoformat()
    prefix = os.getenv("R2_PREFIX", "raw").strip("/")
    bucket = env("R2_BUCKET")

    s3 = boto3.client(
        "s3", endpoint_url=env("R2_ENDPOINT"),
        aws_access_key_id=env("R2_ACCESS_KEY_ID"),
        aws_secret_access_key=env("R2_SECRET_ACCESS_KEY"),
        region_name="auto",
        config=Config(request_checksum_calculation="when_required",
                      response_checksum_validation="when_required",
                      retries={"max_attempts": 5, "mode": "standard"}),
    )
    db = pymysql.connect(
        host=env("MYSQL_HOST"), port=int(env("MYSQL_PORT", "3306")),
        user=env("MYSQL_USER"), password=env("MYSQL_PASSWORD"), database=env("MYSQL_DB"),
        charset="utf8mb4", cursorclass=pymysql.cursors.DictCursor, read_timeout=300,
    )

    failed = []
    try:
        for table, sql in TABLES.items():
            try:
                with db.cursor() as cur:
                    cur.execute(sql)
                    rows = cur.fetchall()
                buf = io.BytesIO()
                with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
                    for row in rows:
                        row["_exported_at"] = exported_at
                        gz.write((json.dumps(row, default=str, ensure_ascii=False) + "\n").encode("utf-8"))
                key = f"{prefix}/mysql/{table}/snapshot_date={snapshot}/{table}.jsonl.gz"
                s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue(),
                              ContentType="application/x-ndjson", ContentEncoding="gzip")
                log.info("OK    %-24s %7d rows -> %s", table, len(rows), key)
            except Exception as e:
                failed.append(table)
                log.error("FAIL  %-24s %s", table, e)
    finally:
        db.close()

    if failed:
        raise SystemExit(f"Failed tables: {', '.join(failed)}")
    log.info("All %d tables exported for snapshot %s", len(TABLES), snapshot)


if __name__ == "__main__":
    main()
