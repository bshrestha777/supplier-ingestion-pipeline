# Supplier Ingestion Pipeline

An event-driven AWS pipeline that reads supplier order files as they land in S3, with infrastructure defined in CloudFormation and code deployed by GitHub Actions without stored AWS keys.

## How it works

```mermaid
flowchart LR
    A[Supplier CSV] -->|upload to incoming/| B[(S3 bucket)]
    B -->|ObjectCreated event| C[Lambda<br/>Python 3.13]
    C -->|parsed orders| D[CloudWatch Logs]
    E[GitHub Actions] -->|OIDC role, manual deploy| C
```

1. A CSV is uploaded under the `incoming/` prefix.
2. S3 sends an `ObjectCreated` event to the Lambda function.
3. The function reads the file, parses each row, and logs the orders and the total count.

## Built with

Python, boto3, AWS Lambda, S3, IAM, CloudFormation, GitHub Actions

## Design choices

- **No long-lived AWS keys.** GitHub Actions assumes an IAM role through OIDC and gets temporary credentials.
- **Narrow Lambda permissions.** The execution role can write logs and read objects from this one bucket.
- **Checks before merge.** Each pull request to `main` runs a Python syntax check. Deployments are started by hand from the Actions tab.

## Repository layout

| Path | Contents |
| --- | --- |
| `Lambda/handler.py` | Function that reads and parses the CSV |
| `InfraStructure/template.yaml` | Bucket, IAM role, Lambda function and invoke permission |
| `InfraStructure/s3-notification.json` | S3 event configuration for the `incoming/` prefix |
| `.github/workflows/` | CI and deployment workflows |
| `sample-data/orders.csv` | Example input |

## Try it

With the stack deployed and the S3 notification applied:

```bash
aws s3 cp sample-data/orders.csv s3://YOUR_BUCKET/incoming/orders.csv
aws logs tail /aws/lambda/supplier-ingestion-processor-dev --follow
```

The deployment workflow is started by hand and needs two GitHub repository variables: `AWS_DEPLOY_ROLE_ARN` and `AWS_REGION`.

## Current limits

- This is a personal project with one `dev` environment and sample data.
- The deployment workflow updates the Lambda code only. Stack changes and the S3 notification are applied by hand.
- The Lambda package must already be in the bucket when the function is created, so a first deployment takes two steps.

## Next steps

- [ ] Validate rows and move bad files to a `rejected/` prefix
- [ ] Write cleaned output to S3 as Parquet
- [ ] Add unit tests to CI
- [ ] Deploy the full stack from GitHub Actions
