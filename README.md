# AWS Iceberg Data Pipeline with CDC

End-to-end data pipeline using AWS CDK, Glue, S3, Apache Iceberg, and Athena with CDC (Change Data Capture) support.

## Architecture Overview

```
┌─────────────┐      ┌──────────────┐      ┌─────────────┐
│   RAW S3    │────▶│  AWS Glue    │─────▶│  GOLD S3    │
│   Bucket    │      │  ETL Job     │      │  (Iceberg)  │
└─────────────┘      └──────────────┘      └─────────────┘
      │                     │                      │
      │                     │                      │
      ▼                     ▼                      ▼
┌─────────────┐      ┌──────────────┐      ┌─────────────┐
│   Lambda    │      │     Glue     │      │   Athena    │
│  Trigger    │      │   Catalog    │      │   Queries   │
└─────────────┘      └──────────────┘      └─────────────┘
```

### Data Flow
1. CSV files uploaded to RAW S3 bucket (`input/` prefix)
2. S3 event triggers Lambda function
3. Lambda starts Glue ETL job
4. Glue job reads CSV, performs transformations
5. Glue job performs MERGE operation (INSERT/UPDATE) into Iceberg table
6. Data written to GOLD S3 bucket in Iceberg format
7. Table registered in Glue Data Catalog
8. Query data via Athena with versioning/time-travel support

## Prerequisites

- AWS Account with appropriate permissions
- Node.js 20+ and npm
- AWS CLI configured
- AWS CDK CLI installed: `npm install -g aws-cdk`
- Python 3.12+ (for testing)

## Project Structure

```
iceberg-pipeline/
├── bin/
│   └── iceberg-pipeline.ts       # CDK app entry point
├── lib/
│   └── iceberg-pipeline-stack.ts # Main CDK stack
├── scripts/
│   └── iceberg_etl.py            # Glue ETL script
├── data/
│   ├── batch1_inserts.csv        # Initial test data
│   └── batch2_updates.csv        # Update test data
├── sql/
│   └── athena_queries.sql        # Verification queries
├── cdk.json                      # CDK configuration
├── package.json                  # Node dependencies
├── tsconfig.json                 # TypeScript config
└── ...
```

## Installation & Deployment

### Step 1: Clone and Setup

```bash
# Clone the repository
git clone https://github.com/ngunq/iceberg-pipeline.git
cd iceberg-pipeline

# Install dependencies
npm install

# Bootstrap CDK (first time only)
cdk bootstrap
```

### Step 2: Configure (Optional)

Edit `cdk.json` to customize configuration:

```json
{
  "context": {
    "projectName": "iceberg-pipeline",
    "environment": "dev"
  }
}
```

### Step 3: Deploy Infrastructure

```bash
# Synthesize CloudFormation template (optional - to preview)
cdk synth

# Deploy the stack
cdk deploy
```

After deployment, note down the output values:
- RAW Bucket Name
- GOLD Bucket Name
- Scripts Bucket Name
- Glue Database Name
- Glue Job Name

### Step 4: Upload Glue Script

```bash
# Upload the ETL script to S3
aws s3 cp scripts/iceberg_etl.py s3://<SCRIPTS_BUCKET_NAME>/scripts/iceberg_etl.py
```

### Step 5: Test the Pipeline

#### Test Batch 1 (Initial Load)

```bash
# Upload first batch
aws s3 cp data/batch1_inserts.csv s3://<RAW_BUCKET_NAME>/input/batch1_inserts.csv

# This will automatically trigger the Glue job via Lambda
# Wait 2-3 minutes for job to complete

# Check job status
aws glue get-job-runs --job-name <GLUE_JOB_NAME> --max-results 1
```

#### Test Batch 2 (CDC - Updates and Inserts)

```bash
# Upload second batch
aws s3 cp data/batch2_updates.csv s3://<RAW_BUCKET_NAME>/input/batch2_updates.csv

# Wait for job completion
# Check job status again
aws glue get-job-runs --job-name <GLUE_JOB_NAME> --max-results 1
```

## Verification in Athena

### Step 1: Setup Athena

1. Go to AWS Athena console
2. Set up query result location (one-time):
   ```
   s3://<RAW_BUCKET_NAME>/athena-results/
   ```

### Step 2: Query the Iceberg Table

```sql
-- View current data
SELECT * FROM "<DATABASE_NAME>"."transactions"
ORDER BY id;

-- Expected result after Batch 2:
-- id | name  | amount | ts                  | processing_timestamp
-- 1  | Alice | 100    | 2025-10-01 08:00:00 | ...
-- 2  | Bob   | 250    | 2025-10-02 10:00:00 | ... (UPDATED)
-- 3  | Carol | 150    | 2025-10-01 10:00:00 | ...
-- 4  | David | 300    | 2025-10-02 11:00:00 | ... (NEW)
```

### Step 3: Time Travel Queries

```sql
-- View table snapshots
SELECT * FROM "<DATABASE_NAME>"."transactions$snapshots"
ORDER BY committed_at;

-- Query data as of first snapshot (before Bob's update)
SELECT * FROM "<DATABASE_NAME>"."transactions"
FOR SYSTEM_TIME AS OF TIMESTAMP '<snapshot_timestamp>'
ORDER BY id;

-- You should see Bob with amount=200 (original value)

-- Query data from specific snapshot ID
SELECT * FROM "<DATABASE_NAME>"."transactions"
FOR SYSTEM_VERSION AS OF <snapshot_id>
ORDER BY id;
```

### Step 4: View History

```sql
-- Check table history
SELECT * FROM "<DATABASE_NAME>"."transactions$history"
ORDER BY made_current_at;

-- View metadata files
SELECT * FROM "<DATABASE_NAME>"."transactions$files"
LIMIT 10;
```

## Configuration Options

### Environment Variables

The stack accepts the following context variables (in `cdk.json` or via CLI):

```bash
# Deploy with custom configuration
cdk deploy -c projectName=myproject -c environment=prod
```

| Variable | Description | Default |
|----------|-------------|---------|
| `projectName` | Project identifier for resource naming | `iceberg-pipeline` |
| `environment` | Environment (dev/staging/prod) | `dev` |

### Glue Job Parameters

Default arguments can be modified in the CDK stack:

- `workerType`: G.1X, G.2X, G.4X, G.8X
- `numberOfWorkers`: 2 (default), scale up for larger datasets
- `timeout`: 60 minutes (default)

## Monitoring and Debugging

### View Glue Job Logs

```bash
# Get recent job runs
aws glue get-job-runs --job-name <GLUE_JOB_NAME> --max-results 5

# View CloudWatch logs
# Navigate to CloudWatch > Log groups > /aws-glue/jobs/output
```

### Check Lambda Trigger Logs

```bash
# View Lambda function logs
aws logs tail /aws/lambda/<LAMBDA_FUNCTION_NAME> --follow
```

### S3 Data Verification

```bash
# Check RAW bucket
aws s3 ls s3://<RAW_BUCKET_NAME>/input/

# Check GOLD bucket (Iceberg data)
aws s3 ls s3://<GOLD_BUCKET_NAME>/<DATABASE_NAME>/transactions/ --recursive
```

## Troubleshooting

### Common Issues

1. **"Table not found" in Athena**
   - Ensure Glue job completed successfully
   - Check Glue Data Catalog has the table
   - Verify database name in query

2. **Glue Job Fails**
   - Check CloudWatch logs for errors
   - Verify IAM role has required permissions
   - Ensure Glue script was uploaded to S3

3. **Lambda Not Triggering**
   - Verify files are uploaded to `input/` prefix
   - Check files have `.csv` extension
   - Review Lambda function logs

4. **Merge Operation Errors**
   - Ensure `id` column exists in CSV
   - Verify data types are consistent
   - Check for null values in id column

### Enable Debug Logging

Edit Glue job default arguments:
```typescript
'--enable-continuous-cloudwatch-log': 'true',
'--enable-metrics': 'true',
```

## Performance Optimization

### For Large Datasets

1. **Increase Glue Workers**:
   ```typescript
   numberOfWorkers: 10,
   workerType: 'G.2X',
   ```

2. **Partition Iceberg Tables**:
   ```python
   .partitionedBy("year", "month")
   ```

3. **Use Compaction**:
   ```sql
   CALL glue_catalog.system.rewrite_data_files(
     table => '<DATABASE_NAME>.transactions'
   );
   ```

## Cost Optimization

- **S3 Lifecycle Policies**: Automatically delete old RAW files (90 days default)
- **Glue Job Scheduling**: Use workflow triggers instead of continuous monitoring
- **Athena Query Optimization**: Use partitioning and limit result sizes

## Clean Up

To avoid ongoing charges, destroy the infrastructure:

```bash
# Delete all S3 objects first
aws s3 rm s3://<RAW_BUCKET_NAME> --recursive
aws s3 rm s3://<GOLD_BUCKET_NAME> --recursive
aws s3 rm s3://<SCRIPTS_BUCKET_NAME> --recursive

# Destroy the stack
cdk destroy
```

## Advanced Features

### Bonus Implementations

1. **Snapshot Retention** (In Progress)
   - Automatically expire old snapshots
   - Configure retention in Iceberg table properties

2. **Data Quality Checks**
   - Add AWS Glue Data Quality rules
   - Implement validation in ETL script

3. **Step Functions Orchestration**
   - Chain multiple Glue jobs
   - Handle errors and retries

4. **CloudWatch Alarms**
   - Monitor job failures
   - Track processing times
   - Alert on data anomalies

## Additional Resources

- [Apache Iceberg Documentation](https://iceberg.apache.org/)
- [AWS Glue with Iceberg](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-format-iceberg.html)
- [AWS CDK Documentation](https://docs.aws.amazon.com/cdk/latest/guide/home.html)
- [Athena Iceberg Support](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg.html)




