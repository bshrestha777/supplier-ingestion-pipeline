"""Lambda entry point: read supplier files announced on SQS and write clean rows to S3.

Output names come from the input name, so a retry overwrites its own output instead of
adding duplicates. Files that keep failing move to the dead-letter queue.
"""

import json
import logging
import re
import urllib.parse
from collections import Counter

import boto3

from ingest.normalize import FileError, normalize

logger = logging.getLogger()
logger.setLevel(logging.INFO)
s3 = boto3.client("s3")

KEY = re.compile(
    r"^incoming/supplier=(?P<supplier>[a-z0-9_-]+)/(?P<date>\d{4}-\d{2}-\d{2})\.(csv|jsonl)$"
)


def _json_lines(rows: list[dict]) -> bytes:
    return "".join(json.dumps(row) + "\n" for row in rows).encode()


def output_files(key: str, text: str) -> tuple[dict[str, bytes], dict]:
    """Return the files to write for one input file, and its audit record."""
    match = KEY.match(key)
    if not match:
        raise FileError(f"unexpected file name: {key}")
    supplier, file_date = match["supplier"], match["date"]
    accepted, rejected = normalize(text, supplier, file_date, key)
    audit = {
        "source_file": key,
        "file_date": file_date,
        "rows_read": len(accepted) + len(rejected),
        "rows_accepted": len(accepted),
        "rows_rejected": len(rejected),
        "reasons": dict(Counter(row["reason"] for row in rejected)),
    }
    name = f"file_date={file_date}/{supplier}"
    files = {
        f"validated/{name}.jsonl": _json_lines(accepted),
        f"quarantine/{name}.jsonl": _json_lines(rejected),
        f"audit/{name}.json": json.dumps(audit).encode(),
    }
    return files, audit


def process(bucket: str, key: str) -> None:
    text = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8-sig")
    files, audit = output_files(key, text)
    for name, body in files.items():
        s3.put_object(Bucket=bucket, Key=name, Body=body)
    logger.info(json.dumps({"event": "file_processed", **audit}))


def lambda_handler(event, context):
    """Report failures per message, so one bad file does not repeat the whole batch."""
    failures = []
    for message in event["Records"]:
        try:
            # S3 sends a test message without "Records" when notifications are set up.
            for record in json.loads(message["body"]).get("Records", []):
                process(
                    record["s3"]["bucket"]["name"],
                    urllib.parse.unquote_plus(record["s3"]["object"]["key"]),
                )
        except Exception:
            logger.exception("Could not process message %s", message["messageId"])
            failures.append({"itemIdentifier": message["messageId"]})
    return {"batchItemFailures": failures}
