import os, json
from datetime import datetime, timezone
import requests
import boto3
from dotenv import load_dotenv

load_dotenv()

BUCKET = os.environ["BUCKET"]
DATASET_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
STATE_KEY = "raw/nyc_311/state/watermark.json"

PAGE_LIMIT = int(os.getenv("PAGE_LIMIT", "5000"))
MAX_PAGES = int(os.getenv("MAX_PAGES", "20"))

s3 = boto3.client("s3")

import botocore

def get_watermark():
    try:
        obj = s3.get_object(Bucket=BUCKET, Key=STATE_KEY)
        state = json.loads(obj["Body"].read().decode("utf-8"))
        return state.get("last_created_date", "1970-01-01T00:00:00.000")
    except botocore.exceptions.ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("NoSuchKey", "404"):
            return "1970-01-01T00:00:00.000"
        raise

def set_watermark(ts: str) -> None:
    body = json.dumps({"last_created_date": ts}, separators=(",", ":")).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=STATE_KEY, Body=body, ContentType="application/json")

def fetch_page(last_ts: str, offset: int):
    # Keep the payload small while learning
    params = {
        "$select": ",".join([
            "unique_key","created_date","agency","complaint_type","descriptor",
            "borough","status","resolution_description","latitude","longitude"
        ]),
        "$where": f"created_date > '{last_ts}'",
        "$order": "created_date ASC",
        "$limit": str(PAGE_LIMIT),
        "$offset": str(offset),
    }
    r = requests.get(DATASET_URL, params=params, timeout=30, headers={"User-Agent":"Mozilla/5.0"})
    r.raise_for_status()
    return r.json()

def main():
    last_ts = get_watermark()
    now = datetime.now(timezone.utc)
    prefix = f"raw/nyc_311/incremental/ingest_date={now:%Y-%m-%d}/hour={now:%H}/"

    total = 0
    max_created = None
    offset = 0

    for page in range(MAX_PAGES):
        rows = fetch_page(last_ts, offset)
        if not rows:
            break

        for r in rows:
            cd = r.get("created_date")
            if cd and (max_created is None or cd > max_created):
                max_created = cd

        key = f"{prefix}page={page:04d}_{now:%H%M%S%f}.json"
        s3.put_object(
            Bucket=BUCKET,
            Key=key,
            Body=(json.dumps(rows) + "\n").encode("utf-8"),
            ContentType="application/json",
        )

        total += len(rows)
        offset += PAGE_LIMIT

        if len(rows) < PAGE_LIMIT:
            break

    if max_created:
        set_watermark(max_created)

    print(json.dumps({
        "previous_watermark": last_ts,
        "new_watermark": max_created or last_ts,
        "rows_written": total,
        "s3_prefix": prefix
    }, indent=2))

if __name__ == "__main__":
    main()