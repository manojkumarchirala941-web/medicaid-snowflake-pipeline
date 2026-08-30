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

Healthy state:

executionState = RUNNING
pendingFileCount = 0
numOutstandingMessagesOnChannel = 0
Tasks
SHOW TASKS IN SCHEMA MEDICAID_LAB.CONTROL;

Expected:

PROVIDER_STREAM_TO_WORK_TASK = STARTED
PROVIDER_PROCESS_TASK = STARTED
Streams
SHOW STREAMS IN SCHEMA MEDICAID_LAB.CONTROL;

Expected:

stale = false
Recent Pipeline Audit
SELECT *
FROM MEDICAID_LAB.CONTROL.PIPELINE_AUDIT
ORDER BY CREATED_TS DESC
LIMIT 20;

Review:

STATUS
SOURCE_COUNT
VALID_COUNT
REJECT_COUNT
INSERT_COUNT
UPDATE_COUNT
ERROR_MESSAGE
4. Snowpipe Failure
Symptoms
Files exist in S3 but are not appearing in BRONZE
pendingFileCount increases
SQS messages remain outstanding
Snowpipe reports an error
Investigation
SELECT SYSTEM$PIPE_STATUS(
    'MEDICAID_LAB.CONTROL.CLAIMS_PIPE'
);

Check:

Pipe execution state
Pending files
Outstanding SQS messages
Last ingested file
Last received notification

Also confirm the expected file exists in the configured S3 path.

Recovery

Determine whether the failure is caused by:

bad file format
incorrect column count
invalid delimiter
compression problem
S3 notification issue
stage/integration permissions

Correct the source or configuration before retrying ingestion.

Do not manually reload a file until checking Snowflake COPY history to avoid duplicate processing.

5. Task Failure
Symptoms
Provider data stops progressing
Task state is suspended
PIPELINE_AUDIT contains FAILED records
Investigation
SELECT *
FROM TABLE(
    INFORMATION_SCHEMA.TASK_HISTORY(
        SCHEDULED_TIME_RANGE_START => DATEADD('hour', -24, CURRENT_TIMESTAMP())
    )
)
ORDER BY SCHEDULED_TIME DESC;

Check:

task name
state
error code
error message
query ID
Recovery

Fix the underlying SQL, procedure, or data issue first.

Then resume the root task if required:

ALTER TASK MEDICAID_LAB.CONTROL.PROVIDER_STREAM_TO_WORK_TASK RESUME;

Verify downstream processing after recovery.

6. Reject Count Spike

Reject records are expected when source data violates validation rules.

A reject count is not automatically a pipeline failure.

Investigation
SELECT
    REJECT_REASON,
    COUNT(*) AS REJECT_COUNT
FROM MEDICAID_LAB.REJECTS.CLAIMS_REJECT
GROUP BY REJECT_REASON
ORDER BY REJECT_COUNT DESC;

Typical claims validation failures:

MISSING_CLAIM_ID
INVALID_SERVICE_FROM_DATE
INVALID_PAID_AMOUNT
Action

Compare the current reject percentage with normal historical behavior.

Escalate when:

reject volume suddenly increases
a new reject reason appears
most records in a batch fail validation
valid records are incorrectly rejected

Do not delete rejected records without investigation.

7. Reconciliation Failure

For every batch:

SOURCE_COUNT should equal:

VALID_COUNT + REJECT_COUNT

Example:

8,000 source
= 7,991 valid
+ 9 rejected

If the numbers do not reconcile:

Check PIPELINE_AUDIT.
Check reject tables.
Check whether the batch was partially processed.
Check transaction/rollback history.
Verify whether the same batch was executed more than once.

Do not mark the batch successful until the discrepancy is explained.

8. Restartability

If a pipeline fails partway through processing:

Identify the failed BATCH_ID.
Review PIPELINE_AUDIT.
Determine the last successfully committed processing step.
Correct the failure.
Restart using the existing batch/restart logic.
Verify that previously processed records are not duplicated.
Confirm reconciliation after restart.

Successful restart must produce a new SUCCESS audit record.

9. Rollback

If a transformation writes incorrect data:

Stop downstream processing when necessary.
Identify the affected BATCH_ID.
Determine the affected target records.
Apply the documented rollback procedure.
Correct the transformation logic.
Reprocess the batch.
Validate source, valid, reject, insert, and update counts.

Never delete production data manually without identifying the affected batch.

10. CI/CD Deployment Failure

Repository:
manojkumarchirala941-web/medicaid-snowflake-pipeline

Workflow:
Snowflake CI/CD Deployment

Investigation

GitHub
→ Actions
→ Snowflake CI/CD Deployment
→ failed workflow
→ failed step

Typical areas:

Python syntax validation
dependency installation
Snowflake OIDC authentication
SQL compilation
insufficient Snowflake privileges
deployment validation tests
Recovery

Fix the issue in a feature branch.

Do not make an undocumented direct production change to bypass a failed deployment.

Create/update the pull request and allow CI/CD to validate the fix before merging.

11. Cortex Search Failure
Health Check
SELECT SNOWFLAKE.CORTEX.SEARCH_PREVIEW(
    'MEDICAID_LAB.GOLD.MEDICAID_POLICY_SEARCH',
    '{
      "query": "member eligibility",
      "columns": ["POLICY_TEXT", "TOPIC", "DOCUMENT_NAME"],
      "limit": 1
    }'
);

If no relevant results are returned, investigate:

Search service availability
indexing/refresh status
source policy chunks
AI application role privileges
12. Cortex Generation Failure

Test using the application role:

USE ROLE MEDICAID_AI_APP_ROLE;
USE SECONDARY ROLES NONE;

SELECT SNOWFLAKE.CORTEX.COMPLETE(
    'llama3.1-8b',
    'Reply with only the word READY.'
);

Expected:

READY

If it fails, check:

CORTEX_USER access
warehouse access
AI application role
model availability
Snowflake service status
13. Security

Application runtime role:

MEDICAID_AI_APP_ROLE

The role should have only the privileges required for:

MEDICAID_LAB database usage
GOLD schema usage
MEDICAID_LEARN_WH usage
MEDICAID_POLICY_SEARCH usage
SNOWFLAKE.CORTEX_USER

The AI application role should not have direct BRONZE data access or pipeline modification privileges.

PUBLIC should not receive SNOWFLAKE.CORTEX_USER.

14. Cost Monitoring

Warehouse:
MEDICAID_LEARN_WH

Configuration:

X-Small
Auto Suspend = 60 seconds
Auto Resume = enabled

Resource Monitor:
MEDICAID_LAB_RM

Cost-control practices:

Keep warehouse X-Small unless performance requires scaling.
Avoid unnecessary full-table scans.
Persist expensive AI extraction/parsing results.
Do not execute paid AI regression tests on every deployment.
Investigate unexpected warehouse runtime.
Suspend unused compute.
15. Incident Priority
P1 - Critical

Examples:

Entire production pipeline unavailable
no claims ingestion
major data corruption
security exposure

Immediate investigation and escalation required.

P2 - High

Examples:

one pipeline or task failing
significant reject spike
reconciliation mismatch
Cortex application unavailable

Investigate during the active support window and escalate when required.

P3 - Medium / Low

Examples:

individual bad source records
non-critical reporting issue
expected validation rejects
documentation issue

Track and resolve through the normal engineering process.

16. Production Support Principle

Do not immediately rerun a failed pipeline.

First determine:

Failure
→ Root cause
→ Impact
→ Last successful step
→ Corrective action
→ Restart or rollback
→ Reconciliation
→ Monitoring confirmation

A pipeline is considered recovered only after processing completes successfully and the resulting data is reconciled.


This runbook captures the scenarios we actually tested in the project—Snowpipe, Tasks, validation/rejects, reconciliation, restartability, rollback, CI/CD, Cortex, security, and cost control.

After the file is created, **do not run anything in Snowflake yet**. The next step will be to put this documentation into a small Git feature branch and merge it through the same GitHub process, giving us the final project closeout. 
