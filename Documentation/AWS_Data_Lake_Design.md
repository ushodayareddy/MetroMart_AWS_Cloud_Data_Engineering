# MetroMart AWS Serverless Data Lake Design

## 1. Implementation Environment

The project uses a reproducible local simulation
of AWS cloud data engineering services.

No live AWS infrastructure was deployed.

## 2. AWS Service Mapping

| AWS Service | Local Equivalent |
|---|---|
| Amazon S3 | Local filesystem |
| Amazon Kinesis | JSON streaming simulator |
| AWS Glue | PySpark |
| Glue Data Catalog | DuckDB catalog |
| Amazon Athena | DuckDB SQL |
| Amazon CloudWatch | Python monitoring |
| DynamoDB | SQLite ingestion ledger |
| Step Functions | Python orchestration |
| IAM | Policy design and permission simulation |

## 3. Data Lake Zones

### Raw Zone

Preserves original source deliveries.

Partition structure:

raw/source=<source>/ingest_date=<date>/run_id=<id>/

Each new source file is identified using SHA-256.
Previously landed files are verified before duplicate
processing is skipped.

Duplicate arrivals are retained in arrival history.

### Quarantine Zone

Stores invalid records with rejection reasons,
source information and processing metadata.

Proposed partitioning:

quarantine/source=<source>/processing_date=<date>/

### Curated Zone

Stores validated and standardised datasets using
compressed Apache Parquet files.

Proposed partitioning:

- Orders by order date.
- Payments by payment date.
- Inventory by event date.
- Deliveries by event date.
- Customers as an unpartitioned dimension initially.

## 4. Partitioning Strategy

Date partitioning reduces unnecessary file scanning
for date-filtered analytical queries.

Source partitioning simplifies operational recovery.

High-cardinality identifiers such as customer_id
and order_id are avoided as partition columns.

Raw run identifiers preserve delivery boundaries.
Curated partitions should consolidate small files
to reduce query overhead.

## 5. Versioning

S3 versioning is proposed to preserve previous
object versions and support accidental overwrite
and deletion recovery.

The local prototype creates separate run directories
and uses exclusive file creation for raw arrivals.

## 6. Encryption

SSE-KMS is proposed for encryption at rest.

Proposed key alias:

alias/metromart-data-lake

The security administration team owns the
customer-managed key and controls its policy.

Annual automatic rotation is proposed.

Key administration and data processing permissions
must be separated.

TLS is required for data transfers in AWS.

Local files are not encrypted by this configuration.

## 7. Public Access Protection

All four S3 Block Public Access settings are enabled
in the proposed configuration.

Anonymous access is prohibited.

Processing and analytics roles receive restricted
permissions according to their responsibilities.

## 8. Lifecycle Management

| Zone | Proposed current-version retention |
|---|---|
| Raw | 365 days |
| Quarantine | 90 days |
| Curated | 730 days |

Raw objects transition to Standard-IA after 30 days
and Glacier Flexible Retrieval after 90 days.

Noncurrent versions have separate expiration rules.

Archived objects may require additional restoration
time. Recent recovery-critical data should remain
available in an immediately accessible storage tier.

Retention periods require business approval before
production deployment.

## 9. Recovery Objectives

Proposed RTO: 30 minutes for recent online data.

Proposed RPO: 15 minutes.

These are design targets. The local simulation
does not guarantee production recovery objectives.

Recovery-critical checkpoints and raw data require
independent backup or replication in production.

## 10. Cost Optimisation

- Compressed Parquet datasets.
- Partition pruning.
- Incremental processing.
- Duplicate ingestion prevention.
- Storage lifecycle transitions.
- Small-file consolidation.
- Restriction of unnecessary analytical scans.

## 11. Implementation Limitations

IAM enforcement, KMS encryption, S3 lifecycle
execution and managed AWS monitoring require
validation in an authorised AWS environment.
