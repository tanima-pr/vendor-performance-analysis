# v3: Event-driven landing check on AWS (Lambda)

In v2, Airflow checks a day's files when its daily run starts. This checks **each file as soon as it
lands in S3**, with no server running, and emails an alert if the file is bad.

```mermaid
flowchart LR
    A[File lands in S3<br/>landing/sales or landing/purchases] -->|Object Created| B[EventBridge rule]
    B --> C[Lambda<br/>Python + DuckDB]
    C -->|every result| D[(DynamoDB)]
    C -->|bad files only| E[SNS email]
    C --> F[CloudWatch logs]
    F -.->|Lambda crashed| G[CloudWatch alarm] --> E
```

| File | What it does |
|---|---|
| `handler.py` | The Lambda. Uses the same row count as the Airflow check (`scripts/check_landing_day.py`) |
| `template.yml` | CloudFormation for everything above, including the IAM role |
| `deploy.sh` | Builds the package and creates or updates the stack |
| `tests/` | 11 tests against a fake AWS (moto) |

## What counts as a bad file

Unreadable or cut off, zero rows, missing its dollar column, or in a path the pipeline would never read.
The Lambda can't notice a file that *never arrives*, because nothing triggers it. The Airflow check still
covers that.

## Design choices

- **Least privilege.** The role can read `landing/sales/` and `landing/purchases/`, read and write items in
  one table, publish to one topic and write to one log group. Nothing else.
- **Duplicate events are safe.** EventBridge can deliver twice. Results are keyed by file and S3's
  `sequencer`, so a repeat is skipped and a corrected re-upload is checked again.
- **Alerts aren't lost.** The alert is sent before the result is saved, so if sending fails the retry sends
  it. The cost is a possible duplicate email.
- **Bad file or broken checker?** A bad file is recorded and alerted. An AWS error is raised, so Lambda
  retries it and the alarm fires.
- **The bucket is outside the stack**, so deleting the stack can't delete the data.

## Deploy

Use a login that can create IAM roles. The pipeline's own AWS user is S3-only on purpose. The simplest is
**CloudShell** in the AWS console, with the region set to `us-east-2`:

```bash
git clone https://github.com/tanima-pr/vendor-performance-analysis.git
cd vendor-performance-analysis
aws/deploy.sh you@example.com your-bucket
```

Then click the confirmation link AWS emails you.

## Try it

```bash
BUCKET=your-bucket
TABLE=$(aws cloudformation describe-stacks --stack-name vendor-landing-check --region us-east-2 \
  --query "Stacks[0].Outputs[?OutputKey=='TableName'].OutputValue" --output text)

# Bad file: wrong path, so dbt and Airflow never read it. Expect an email.
echo broken | aws s3 cp - s3://$BUCKET/landing/sales/lambda-test.parquet

# Good file: copy a real one onto itself, which counts as a new upload.
KEY=landing/sales/load_date=2024-01-01/part-000.parquet
aws s3 cp s3://$BUCKET/$KEY s3://$BUCKET/$KEY --metadata-directive REPLACE

sleep 20
aws dynamodb scan --table-name $TABLE --region us-east-2 --output table
aws s3 rm s3://$BUCKET/landing/sales/lambda-test.parquet
```

## Deployed run (December 16, 2026)

Deployed with `aws/deploy.sh` from CloudShell in `us-east-2`; the stack reached `CREATE_COMPLETE`.
Then the two uploads from **Try it** were made, and the results table was read back:

```bash
aws dynamodb scan --table-name $TABLE --region us-east-2 --no-cli-pager \
  --query "Items[].[checked_at.S, file_key.S, status.S, row_count.N, reason.S]" --output text
```

| Checked (UTC) | File | Status | Rows | Reason |
|---|---|---|---|---|
| 2026-12-17 02:27:29 | `landing/sales/lambda-test.parquet` | BAD | | Path is not `<table>/load_date=YYYY-MM-DD/<file>.parquet` |
| 2026-12-17 02:28:30 | `landing/sales/lambda-test.parquet` | BAD | | Path is not `<table>/load_date=YYYY-MM-DD/<file>.parquet` |
| 2026-12-17 02:28:31 | `landing/sales/load_date=2024-01-01/part-000.parquet` | OK | 24,282 | |

What this shows:

- Each upload to S3 reached the Lambda through EventBridge and was recorded in DynamoDB, with no server running.
- The bad file was uploaded twice. Each upload has its own S3 `sequencer`, so the second one was checked
  again rather than skipped as a duplicate event.
- The real Parquet file passed with its row count, read by the same logic as the Airflow check.

## Test locally

```bash
pip install -r aws/requirements-dev.txt
pytest aws/tests
cfn-lint --ignore-checks W3002 -- aws/template.yml
```

Running the handler's check over the full local year (1,105 files) passed every file and gave
12,825,363 sales rows ($452,062,952.02) and 2,372,474 purchase rows ($321,900,765.53), the same as the
warehouse.

## Remove it

```bash
aws cloudformation delete-stack --stack-name vendor-landing-check --region us-east-2
```

This deletes the function, results table, alerts and logs. The bucket and its files stay.
