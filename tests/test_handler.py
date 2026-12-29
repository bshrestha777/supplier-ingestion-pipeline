import json

import boto3
import pytest
from moto import mock_aws

BUCKET = "test-bucket"
GOOD_KEY = "incoming/supplier=northmed/2026-01-11.csv"
FILE = (
    "po_number,line,sku,qty_ordered,qty_shipped,unit_price,order_date,promised_date,ship_date\n"
    "NO1,1,MS-1001,10,10,9.50,2026-01-02,2026-01-09,2026-01-08\n"
    "NO2,1,,10,10,9.50,2026-01-02,2026-01-09,2026-01-08\n"
)


@pytest.fixture
def aws(monkeypatch):
    with mock_aws():
        from ingest import handler

        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=BUCKET)
        monkeypatch.setattr(handler, "s3", client)
        yield client, handler


def message(message_id, key):
    # S3 URL-encodes object keys in its events.
    body = {
        "Records": [
            {"s3": {"bucket": {"name": BUCKET}, "object": {"key": key.replace("=", "%3D")}}}
        ]
    }
    return {"messageId": message_id, "body": json.dumps(body)}


def read(client, key):
    return client.get_object(Bucket=BUCKET, Key=key)["Body"].read().decode()


def test_file_is_split_into_validated_and_quarantined_rows(aws):
    client, handler = aws
    client.put_object(Bucket=BUCKET, Key=GOOD_KEY, Body=FILE)
    assert handler.lambda_handler({"Records": [message("1", GOOD_KEY)]}, None) == {
        "batchItemFailures": []
    }
    assert read(client, "validated/file_date=2026-01-11/northmed.jsonl").count("\n") == 1
    assert "missing_sku" in read(client, "quarantine/file_date=2026-01-11/northmed.jsonl")
    audit = json.loads(read(client, "audit/file_date=2026-01-11/northmed.json"))
    assert (audit["rows_read"], audit["rows_accepted"], audit["rows_rejected"]) == (2, 1, 1)


def test_retry_does_not_add_files_or_rows(aws):
    client, handler = aws
    client.put_object(Bucket=BUCKET, Key=GOOD_KEY, Body=FILE)
    event = {"Records": [message("1", GOOD_KEY)]}

    def contents():
        listing = client.list_objects_v2(Bucket=BUCKET)["Contents"]
        return {item["Key"]: read(client, item["Key"]) for item in listing}

    handler.lambda_handler(event, None)
    first = contents()
    handler.lambda_handler(event, None)
    assert contents() == first


def test_only_the_failed_message_is_retried(aws):
    client, handler = aws
    client.put_object(Bucket=BUCKET, Key=GOOD_KEY, Body=FILE)
    event = {
        "Records": [
            message("good", GOOD_KEY),
            message("missing", "incoming/supplier=northmed/2026-01-18.csv"),
            message("badname", "incoming/supplier=northmed/latest.csv"),
        ]
    }
    assert handler.lambda_handler(event, None)["batchItemFailures"] == [
        {"itemIdentifier": "missing"},
        {"itemIdentifier": "badname"},
    ]


def test_s3_setup_message_is_ignored(aws):
    _, handler = aws
    event = {"Records": [{"messageId": "1", "body": json.dumps({"Event": "s3:TestEvent"})}]}
    assert handler.lambda_handler(event, None) == {"batchItemFailures": []}
