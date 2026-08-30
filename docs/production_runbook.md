# Medicaid Snowflake Pipeline - Production Support Runbook

## 1. Purpose

This runbook provides operational procedures for monitoring, troubleshooting, recovering, and supporting the Medicaid Snowflake data platform.

Primary data flow:

AWS S3
→ Snowpipe
→ BRONZE
→ Streams
→ Snowpark / SQL transformations
→ Validation and Reject handling
→ SILVER
→ GOLD
→ Cortex AI / Analytics

---

## 2. Main Production Components

### Snowflake

Database:
MEDICAID_LAB

Warehouse:
MEDICAID_LEARN_WH

Schemas:
- BRONZE
- SILVER
- GOLD
- CONTROL
- REJECTS

### Important Pipeline Objects

Snowpipe:
MEDICAID_LAB.CONTROL.CLAIMS_PIPE

Streams:
- MEDICAID_LAB.CONTROL.CLAIMS_RAW_STREAM
- MEDICAID_LAB.CONTROL.PROVIDER_RAW_STREAM

Tasks:
- PROVIDER_STREAM_TO_WORK_TASK
- PROVIDER_PROCESS_TASK

Monitoring:
- MEDICAID_LAB.CONTROL.PIPELINE_AUDIT
- MEDICAID_LAB.CONTROL.BATCH_CONTROL

Reject tables:
- MEDICAID_LAB.REJECTS.CLAIMS_REJECT
- MEDICAID_LAB.REJECTS.PROVIDER_REJECT
- MEDICAID_LAB.REJECTS.PROVIDER_DOCUMENT_REJECT

Cortex Search:
MEDICAID_LAB.GOLD.MEDICAID_POLICY_SEARCH

---

## 3. Daily Pipeline Health Check

Check the following before investigating individual failures.

### Snowpipe

```sql
SELECT SYSTEM$PIPE_STATUS(
    'MEDICAID_LAB.CONTROL.CLAIMS_PIPE'
);
