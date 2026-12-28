# MetroMart governance design

**Scope.** Local tests read three identity policy documents. No AWS resources, root account, keys, credentials or AWS test calls are involved. The public repository contains synthetic source data. Anyone with a local copy can inspect it. A SQL projection alone cannot enforce security.

```mermaid
flowchart LR
    I[Ingestion role] -->|PutObject| R[Private raw zone]
    R -->|GetObject| T[Transformation role]
    T --> Q[Quarantine]
    T --> C[Restricted curated files]
    T -->|Publish allowlisted columns| S[Approved physical copies]
    S --> G[Glue metromart_safe]
    A[Analytics role] --> W[Athena metromart-read]
    W --> G
    W --> B[Isolated encrypted results]
```

| Identity policy | Reads | Writes | Boundary |
|---|---|---|---|
| ingestion_policy.json | None | data/raw/* | No listing, deletes or curated access |
| transformation_policy.json | Raw objects and prefix list | data/curated/* and data/quarantine/* | No delete or catalog changes |
| analytics_policy.json | data/curated/approved/{orders,customers,payments,deliveries,inventory,operations}/ and scoped Glue metadata | Separate results bucket under read/ | Explicit denial of lake object writes and deletes. Raw, quarantine and private customer reads denied. |

## Before any deployment

1. Replace the example lake and results buckets, account 123456789012, ap-south-1 and resource names together. Update corresponding tests. Bucket ARNs govern listing with prefix conditions. Object ARNs govern GetObject and PutObject. No grants outside the role's task. Validate with Access Analyzer, a sandbox principal and real S3, Glue and Athena calls before use.
2. A trust policy identifies who may assume a role. Restrict ingestion to its delivery workload, transformation to the named Glue execution path with source account and source ARN restrictions where supported, and analytics to the approved federated group. Use temporary sessions and MFA for people. A permission policy determines what sessions can do. Limit PassRole to orchestration, review effective grants and use boundaries to prevent extra policies widening access. Separate logging, job scripts, checkpoints, multipart upload and catalog publishing require workload-specific permissions outside these minimal examples.
3. Use unique arrival keys, versioning, conditional create and retention controls to prevent replacement. Block public access at account and bucket levels, disable ACLs, restrict cross-account grants and deny insecure transport in bucket policies with aws:SecureTransport false, accounting for AWS service principals. Versioning alone cannot prevent overwriting the current key. See [S3 security practices](https://docs.aws.amazon.com/AmazonS3/latest/userguide/security-best-practices.html).
4. SSE-S3 uses S3-managed encryption keys. Prefer SSE-KMS for independent key permissions and audit. Configure default encryption and enforce approved keys on uploads. Security owns regional customer-managed keys for raw, private, approved and result zones. Separate administrators from readers. Permit GenerateDataKey for writers and Decrypt for readers through S3 only, restricted by bucket encryption context and key policy. Multipart can also require Decrypt. Add exact key ARNs to role permissions for this deployment. Enable automatic rotation where eligible and retain prior key material for restores. Review access quarterly. See [S3 KMS requirements](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingKMSEncryption.html) and [rotation](https://docs.aws.amazon.com/kms/latest/developerguide/rotate-keys.html).
5. Treat email as restricted even in the demo. Customer and transaction identifiers are linkable. Restrict payment method, segment, error text and fine-grained locations. A trusted transformation publishes separate physical copies. Use pseudonymous join keys and omit email, payment method, customer segment and free-text errors. Validate schemas before publication. Reject unexpected data in approved columns and restrict row-level reports to operations staff. Suppress small groups for wider reporting. Do not register the private source under an approved alias. Block direct S3 reads of private prefixes and access to their KMS keys. For governed column access, configure Lake Formation with no bypassing direct S3 grants.
6. A separate publisher registers only approved Parquet locations, schemas and partitions in metromart_safe. Scope create/update and partition grants to this database and required ancestors. Analytics has read access to the [Glue resource hierarchy](https://docs.aws.amazon.com/athena/latest/ug/fine-grained-access-to-glue-resources.html). No table changes. Restrict [Athena execution](https://docs.aws.amazon.com/athena/latest/ug/workgroups-iam-policy.html) to metromart-read. Enforce encrypted results at s3://metromart-results-example/read/, use separate workgroups and prefixes for different audiences, and set scan limits and alerts. Results are readable directly with [S3 object permission](https://docs.aws.amazon.com/athena/latest/ug/querying.html). Never share that prefix across trust boundaries. Test result retrieval and multipart permissions before release.
7. Send CloudTrail management and selected S3 data events to protected logs. Alert on access denials, public-policy changes, unexpected KMS use, failed runs and excessive scans. Remove sensitive values from errors. Proposed lifecycle, subject to retention approval, expires results after 7 days, reviews quarantine at 30 days, transitions older raw versions after 90 days and retains curated history for agreed replay windows. Test restores before expiry.

## How to demonstrate failure E01

Run `python -m src.security_validation`. Check Evidence/Shreya/permissions.csv for the timestamp, role, action, target, expected decision, actual decision, statement and result. E01 attempts a raw PutObject and must be denied by ProtectLake. E02 proves ingestion can write. For a failure, stop publication, remove broad grants and rerun the suite.

The simulator matches action names without case sensitivity and resource patterns with case sensitivity. It supports these files' prefix conditions, explicit denial and default denial. It does not implement all AWS condition operators, principal evaluation, trust, SCPs, resource policies, KMS or real authorization. Local DuckDB reads trusted test files and projects approved fields. The proposed cloud boundary depends on separate physical copies and enforced storage permissions.
