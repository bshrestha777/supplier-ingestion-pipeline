# Hospital Supply Lakehouse on AWS

An event-driven AWS pipeline that turns purchase order files from hospital suppliers into Apache Iceberg tables. It answers one question for a purchasing team: which suppliers deliver on time and in full?

[![CI](https://github.com/bshrestha777/supplier-ingestion-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/bshrestha777/supplier-ingestion-pipeline/actions/workflows/ci.yml)

Built with Python, PySpark, Apache Iceberg, AWS Lambda, SQS, Glue, Athena and CloudFormation. All data is synthetic.

```mermaid
flowchart LR
    A[Supplier files<br/>CSV, JSON, pipe-delimited] --> B[(S3 incoming)]
    B --> C[SQS queue]
    C --> D[Lambda<br/>check each row]
    C -.->|fails 3 times| E[Dead-letter queue<br/>and alert]
    D --> F[(Validated rows)]
    D --> G[(Quarantine<br/>with reasons)]
    F --> H[Glue PySpark job]
    H --> I[(Iceberg tables)]
    I --> J[Athena]
```

## Try it on a laptop

You need Python 3.11 and Java 17. No AWS account is needed: folders stand in for S3, and Spark runs locally with real Iceberg tables.

```bash
pip install -r requirements-dev.txt
make demo
make test
```

## What the demo produces

Three suppliers send weekly files for six months, 78 files in all. Each supplier uses its own layout, date format and price unit.

| Step | Rows |
| --- | ---: |
| Read from supplier files | 5,728 |
| Accepted | 5,657 |
| Rejected, with a reason | 71 |
| Order lines after merging updates | 2,933 |

The scorecard compares suppliers by month. For May 2026:

| Supplier | On time | Fill rate | Change in on-time rate |
| --- | ---: | ---: | ---: |
| northmed | 87.1% | 98.4% | -5.4 points |
| carewell | 78.4% | 96.9% | -1.3 points |
| pulse | 60.2% | 98.7% | -9.5 points |

*On time* is the share of shipped lines that left by the promised date. *Fill rate* is the share of ordered units that shipped.

## Problems it solves

| Problem | How it is handled |
| --- | --- |
| Every supplier sends a different format | A [contract file](src/ingest/contracts) per supplier maps its columns, dates and prices to one layout |
| An order changes after it is placed | An Iceberg `MERGE` updates the row and ignores anything older |
| AWS delivers the same event twice | Output names come from the input file, so a retry overwrites instead of duplicating |
| One bad file blocks the others | Lambda reports failures per message, and only that file is retried |
| A file keeps failing | It moves to a dead-letter queue, and an alarm sends an alert |
| Rows go missing between steps | The Spark job compares row counts with an audit record for every file and stops if they differ |
| Merges create many small files | Each run compacts the main table |

## Spark choices

- **Read less:** input folders are partitioned by file date, and `--since` skips older ones.
- **Shuffle less:** the small product table is broadcast instead of shuffled.
- **Query less:** `order_lines` is partitioned by order month, so Athena can skip months it does not need.
- **Window functions** pick the newest version of each order line, and compare each supplier with the month before.

## How it is tested

- Unit tests cover all three formats, every kind of rejected row, and files with changed columns.
- Lambda tests run against a simulated S3 and check retries and partial failures.
- An end-to-end test with real Iceberg tables checks that loading in steps gives the same result as one full load.
- GitHub Actions runs all of this, checks the AWS template, and runs the full demo on every pull request.

## Project layout

| Path | Contents |
| --- | --- |
| `src/ingest/` | Lambda function and supplier contracts |
| `jobs/build_lakehouse.py` | Glue PySpark job |
| `infrastructure/template.yaml` | All AWS resources |
| `sql/athena_examples.sql` | Example Athena queries, including time travel |
| `scripts/` | Data generator and local runner |
| `sample-data/` | A few rows in each supplier's format |

## Deploy to AWS

You need an S3 bucket for code packages, and the AWS CLI signed in.

```bash
make deploy ARTIFACT_BUCKET=your-bucket
aws s3 cp reference/products.csv s3://DATA_BUCKET/reference/products.csv
python scripts/generate_data.py
aws s3 sync data/incoming s3://DATA_BUCKET/incoming
aws glue start-job-run --job-name supply-lakehouse-dev-build
```

`DATA_BUCKET` is in the stack outputs. Glue charges for each run, so the daily schedule is off by default. Deleting the stack keeps the data bucket, so empty and delete that yourself.

The same deployment can be started from GitHub Actions. It signs in with short-lived credentials (OIDC) and needs the repository variables `AWS_DEPLOY_ROLE_ARN`, `AWS_REGION` and `ARTIFACT_BUCKET`.

## Limits and next steps

- This version has not been deployed to a live AWS account yet. The Spark job and Iceberg tables are tested locally and in CI, and the template is checked with `cfn-lint`.
- [ ] Deploy to AWS and record run time and cost
- [ ] Receive files over SFTP with AWS Transfer Family
- [ ] Orchestrate the daily run with Airflow

## Author

Badal Shrestha, Data Engineer | [LinkedIn](https://www.linkedin.com/in/badal-shrestha-bb6a72221)
