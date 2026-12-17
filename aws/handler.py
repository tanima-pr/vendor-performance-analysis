"""Lambda: check each sales/purchases file as it lands in S3.

S3 "Object Created" event -> EventBridge -> this function:
  1. download the file and run the same row count the Airflow check uses (scripts/check_landing_day.py)
  2. total its dollar column, which also proves that column exists and can be read
  3. if the file is bad, publish an SNS alert
  4. save the result to DynamoDB

A bad file is a *result* (recorded and alerted), not a crash. Anything else that goes wrong, such as
an AWS permission error, is raised so Lambda retries it and the CloudWatch alarm fires.
"""
import json
import os
import re
import tempfile
from datetime import datetime, timezone
from decimal import Decimal

import boto3
import duckdb

from check_landing_day import count_rows

DOLLAR_COLUMNS = {"sales": "SalesDollars", "purchases": "Dollars"}
KEY_PATTERN = re.compile(
    r"^landing/(?P<table>sales|purchases)/load_date=(?P<day>\d{4}-\d{2}-\d{2})/(?P<name>[\w.-]+\.parquet)$")

s3 = boto3.client("s3")
sns = boto3.client("sns")
results = boto3.resource("dynamodb").Table(os.environ["TABLE_NAME"])


def check_file(bucket, key):
    """Return {status: OK|BAD, ...} for one landed file."""
    match = KEY_PATTERN.match(key)
    if not match:
        # The pipeline only reads landing/<table>/load_date=<day>/*.parquet, so it would silently miss this.
        return {"status": "BAD", "reason": "Path is not <table>/load_date=YYYY-MM-DD/<file>.parquet"}
    table, day, name = match["table"], match["day"], match["name"]
    result = {"table_name": table, "load_date": day}

    with tempfile.TemporaryDirectory() as root:
        folder = os.path.join(root, table, f"load_date={day}")
        os.makedirs(folder)
        path = os.path.join(folder, name)
        s3.download_file(bucket, key, path)

        con = duckdb.connect()
        try:
            _, rows = count_rows(con, root, table, day)
            # Whole cents, so adding floats in a different order can't change the total.
            cents = con.sql(f"select sum(cast(round({DOLLAR_COLUMNS[table]} * 100) as bigint)) "
                            f"from read_parquet('{path}')").fetchall()[0][0]
        except duckdb.OutOfMemoryException:
            raise  # our problem, not the file's
        except duckdb.Error as e:
            return {**result, "status": "BAD", "reason": str(e).replace(root, "")[:500]}
        finally:
            con.close()

    if rows == 0:
        return {**result, "status": "BAD", "reason": "File has no rows", "row_count": 0}
    return {**result, "status": "OK", "row_count": rows, "dollars": Decimal(int(cents or 0)) / 100}


def handler(event, context):
    bucket = event["detail"]["bucket"]["name"]
    obj = event["detail"]["object"]
    key = obj["key"]
    if key.endswith("/"):  # a "folder" made in the S3 console
        return {"status": "IGNORED"}

    # EventBridge can deliver an event more than once. The sequencer identifies this upload of the file,
    # so a repeat is skipped, while a corrected re-upload gets its own check and its own row.
    item_key = {"file_key": key, "sequencer": obj["sequencer"]}
    previous = results.get_item(Key=item_key, ConsistentRead=True).get("Item")
    if previous:
        print(json.dumps({"message": "duplicate event skipped", **item_key}))
        return {"status": previous["status"]}

    result = check_file(bucket, key)

    # Alert before saving: if publishing fails, the retry must not find a saved row and skip the alert.
    if result["status"] == "BAD":
        sns.publish(
            TopicArn=os.environ["TOPIC_ARN"],
            Subject="Bad file landed in the vendor pipeline",
            Message=f"File: s3://{bucket}/{key}\nReason: {result['reason']}\n",
        )
    results.put_item(Item={**item_key, **result, "size_bytes": obj.get("size", 0),
                           "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds")})
    print(json.dumps({"message": "checked", "file_key": key, **result}, default=str))
    return {"status": result["status"]}
