"""Tests for the landing-check Lambda against a fake AWS (moto): no account or credentials needed."""
import importlib
import json
import sys
from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("moto", reason="pip install -r aws/requirements-dev.txt")
boto3 = pytest.importorskip("boto3")
from botocore.exceptions import ClientError  # noqa: E402
from moto import mock_aws  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
BUCKET = "test-landing"
SALES_KEY = "landing/sales/load_date=2024-01-01/part-000.parquet"


class FakeAws:
    """The handler plus the fake bucket, table and alert queue it talks to."""

    def __init__(self, handler, s3, table, sqs, queue_url):
        self.handler, self.s3, self.table, self.sqs, self.queue_url = handler, s3, table, sqs, queue_url

    def land(self, key, body, sequencer="001"):
        self.s3.put_object(Bucket=BUCKET, Key=key, Body=body)
        return self.send(key, len(body), sequencer)

    def send(self, key, size=0, sequencer="001"):
        return self.handler.handler({"detail": {
            "bucket": {"name": BUCKET}, "object": {"key": key, "size": size, "sequencer": sequencer}}}, None)

    def rows(self):
        return self.table.scan()["Items"]

    def alerts(self):
        messages = self.sqs.receive_message(QueueUrl=self.queue_url, MaxNumberOfMessages=10).get("Messages", [])
        return [json.loads(m["Body"])["Message"] for m in messages]


@pytest.fixture
def aws(monkeypatch):
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(name, "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-2")
    monkeypatch.syspath_prepend(str(ROOT / "aws"))
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    with mock_aws():
        s3, sns, sqs = (boto3.client(n) for n in ("s3", "sns", "sqs"))
        s3.create_bucket(Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": "us-east-2"})
        table = boto3.resource("dynamodb").create_table(
            TableName="results", BillingMode="PAY_PER_REQUEST",
            AttributeDefinitions=[{"AttributeName": n, "AttributeType": "S"} for n in ("file_key", "sequencer")],
            KeySchema=[{"AttributeName": "file_key", "KeyType": "HASH"},
                       {"AttributeName": "sequencer", "KeyType": "RANGE"}])
        topic = sns.create_topic(Name="alerts")["TopicArn"]
        queue_url = sqs.create_queue(QueueName="inbox")["QueueUrl"]
        queue_arn = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=queue_arn)
        monkeypatch.setenv("TABLE_NAME", "results")
        monkeypatch.setenv("TOPIC_ARN", topic)
        sys.modules.pop("handler", None)
        yield FakeAws(importlib.import_module("handler"), s3, table, sqs, queue_url)
        sys.modules.pop("handler", None)


def parquet(**columns):
    return pd.DataFrame(columns).to_parquet(index=False)


GOOD = parquet(Brand=[1, 2, 3], SalesDollars=[0.1, 0.2, 10.25])


def test_good_file_is_recorded_without_an_alert(aws):
    assert aws.land(SALES_KEY, GOOD) == {"status": "OK"}
    [row] = aws.rows()
    assert (row["status"], row["table_name"], row["load_date"]) == ("OK", "sales", "2024-01-01")
    assert row["row_count"] == 3
    assert str(row["dollars"]) == "10.55"
    assert aws.alerts() == []


def test_purchases_use_their_own_dollar_column(aws):
    key = "landing/purchases/load_date=2024-01-02/part-000.parquet"
    assert aws.land(key, parquet(Dollars=[5.0, 7.5])) == {"status": "OK"}
    assert str(aws.rows()[0]["dollars"]) == "12.5"


@pytest.mark.parametrize("key, body, reason", [
    (SALES_KEY, GOOD[:len(GOOD) // 2], "magic bytes"),                    # cut off mid-upload
    (SALES_KEY, b"", "too small"),                                        # zero bytes
    (SALES_KEY, parquet(Brand=[1]), "SalesDollars"),                      # column missing
    (SALES_KEY, parquet(SalesDollars=pd.Series([], dtype=float)), "no rows"),
    ("landing/sales/2024-01-01.parquet", GOOD, "Path is not"),            # the pipeline would never read it
])
def test_bad_file_is_recorded_and_alerted(aws, key, body, reason):
    assert aws.land(key, body) == {"status": "BAD"}
    [row] = aws.rows()
    assert row["status"] == "BAD" and reason.lower() in row["reason"].lower()
    [alert] = aws.alerts()
    assert key in alert and reason.lower() in alert.lower()


def test_duplicate_event_is_skipped_but_a_fixed_file_is_rechecked(aws):
    aws.land(SALES_KEY, b"broken", sequencer="001")
    assert aws.send(SALES_KEY, sequencer="001") == {"status": "BAD"}
    assert len(aws.alerts()) == 1 and len(aws.rows()) == 1
    assert aws.land(SALES_KEY, GOOD, sequencer="002") == {"status": "OK"}
    assert [r["status"] for r in sorted(aws.rows(), key=lambda r: r["sequencer"])] == ["BAD", "OK"]


def test_aws_errors_are_raised_so_lambda_retries(aws):
    with pytest.raises(ClientError):
        aws.send("landing/sales/load_date=2024-01-01/gone.parquet")
    assert aws.rows() == [] and aws.alerts() == []


def test_failed_alert_is_not_lost(aws, monkeypatch):
    publish = aws.handler.sns.publish

    def fail(**_):
        raise RuntimeError("SNS is down")
    monkeypatch.setattr(aws.handler.sns, "publish", fail)
    with pytest.raises(RuntimeError):
        aws.land(SALES_KEY, b"broken")
    monkeypatch.setattr(aws.handler.sns, "publish", publish)
    aws.send(SALES_KEY)  # Lambda's automatic retry
    assert len(aws.alerts()) == 1


def test_console_folders_are_ignored(aws):
    assert aws.send("landing/sales/load_date=2024-01-01/") == {"status": "IGNORED"}
    assert aws.rows() == []
