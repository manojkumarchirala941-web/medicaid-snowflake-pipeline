# Medicaid Snowflake Data Engineering & AI Platform

This project is a hands-on Snowflake data engineering lab designed around a Medicaid-style healthcare use case.

It demonstrates an end-to-end data platform covering ingestion, transformation, metadata-driven processing, CDC/SCD logic, orchestration, validation, monitoring, security, CI/CD, and Snowflake Cortex AI/RAG capabilities.

## Project Goals

The project is designed to simulate a real enterprise Snowflake implementation with:

- AWS S3 ingestion
- Snowpipe
- Bronze / Silver / Gold architecture
- Metadata-driven validation
- CDC and incremental processing
- Provider SCD Type 2
- Snowpark Python
- Streams and Tasks
- Audit and reconciliation
- Failure handling and restartability
- RBAC and secure views
- GitHub-based version control
- CI/CD deployment
- Snowflake Cortex AI / RAG

## Architecture

```text
AWS S3
   |
   v
Snowpipe / External Stage
   |
   v
BRONZE
   |
   v
Metadata-Driven Validation
   |
   +----> REJECTS
   |
   v
SILVER
   |
   v
Streams / Tasks / Snowpark
   |
   v
GOLD
   |
   +----> Analytics Views
   |
   +----> Secure Views
   |
   v
Cortex AI / RAG
Project Structure
medicaid-snowflake-pipeline/
│
├── sql/
│   ├── 01_foundation.sql
│   ├── 02_bronze.sql
│   ├── 03_silver.sql
│   ├── 04_control_metadata.sql
│   ├── 05_procedures.sql
│   ├── 06_tasks.sql
│   ├── 07_gold.sql
│   └── 08_security.sql
│
├── python/
│   ├── audit.py
│   ├── claims_load.py
│   ├── claims_snowpark.py
│   ├── claims_validation.py
│   └── metadata.py
│
├── tests/
│   ├── deployment_validation.sql
│   ├── pre_task_verification.sql
│   ├── final_health_check.sql
│   ├── credit_usage_check.sql
│   ├── metadata_test.py
│   └── validation_test.py
│
├── .gitignore
└── README.md
Snowflake Layers
Bronze

Raw ingestion layer for source data.

Main tables:

CLAIMS_RAW
PROVIDER_RAW
MEMBER_RAW
ELIGIBILITY_RAW
Silver

Validated and transformed data layer.

Main tables:

CLAIMS
PROVIDER

The Provider pipeline implements SCD Type 2 processing.

Rejects

Stores invalid records that fail metadata-driven validation.

Main tables:

CLAIMS_REJECT
PROVIDER_REJECT
Control

Contains metadata and operational objects used by the pipeline.

Examples:

PIPELINE_CONFIG
VALIDATION_RULES
COLUMN_MAPPINGS
PIPELINE_AUDIT
BATCH_CONTROL
DEPLOYMENT_HISTORY
Incremental work tables
Streams
Tasks
Monitoring views
Gold

Business-facing analytical layer.

Examples:

PROVIDER_CURRENT_VW
PROVIDER_SUMMARY_VW
PROVIDER_SPECIALTY_SUMMARY_VW
CLAIMS_BY_PROVIDER_VW
CLAIMS_PROVIDER_SUMMARY_VW
CLAIMS_BY_SPECIALTY_VW
PROVIDER_SECURE_VW
Incremental Processing

Provider incremental processing uses:

PROVIDER_RAW
    |
    v
PROVIDER_RAW_STREAM
    |
    v
PROVIDER_STREAM_TO_WORK_TASK
    |
    v
PROVIDER_INCREMENTAL_WORK
    |
    v
PROVIDER_PROCESS_SP
    |
    v
SILVER.PROVIDER

The Provider pipeline supports:

Incremental ingestion
Validation
Reject handling
SCD Type 2
Audit logging
Batch control
Reconciliation
Transaction handling
Failure tracking
Security

The project includes role-based access control using:

MEDICAID_ANALYST_ROLE
MEDICAID_DATA_ENGINEER_ROLE
MEDICAID_PIPELINE_ROLE
MEDICAID_ADMIN_ROLE

The Gold layer also includes a secure Provider view that masks sensitive Provider information for restricted roles.

Cost Controls

The lab uses:

X-Small Snowflake warehouse
60-second auto-suspend
Resource Monitor
Monthly credit quota
Conditional task execution

These controls help keep lab compute usage low.

Testing and Validation

Validation includes:

Metadata validation tests
Deployment validation
Stream checks
Task-state checks
Monitoring checks
RBAC verification
Gold view compilation
Secure view validation
Credit usage checks
CI/CD

The next phase of the project adds GitHub-based CI/CD.

The deployment pipeline will:

Store all deployment code in GitHub
Use branches and pull requests
Run automated deployment using GitHub Actions
Deploy SQL files to Snowflake in sequence
Run validation after deployment
Record deployment history
Cortex AI / RAG

The AI phase will extend the platform with:

AI_EXTRACT / Document AI
Vector embeddings
Cortex Search
Retrieval-Augmented Generation
AI_COMPLETE
Cortex Analyst
Semantic models
Snowpark ML

The goal is to support Medicaid-style natural-language analytics and document-based question answering.

Current Status
Snowflake Foundation          Complete
S3 / Ingestion                Complete
Bronze / Silver               Complete
Metadata Framework            Complete
SCD Type 2                    Complete
Streams / Tasks               Complete
Monitoring                    Complete
Gold Layer                    Complete
Security / RBAC               Complete
Deployment Validation         Complete
Git / GitHub                  In Progress
CI/CD                         Pending
Cortex AI / RAG               Pending
Final Documentation           Pending
Technologies
Snowflake
Snowpark Python
SQL
AWS S3
Snowpipe
Streams
Tasks
Git
GitHub
GitHub Actions
Snowflake Cortex AI
Purpose

This project is intended as a realistic enterprise-style Snowflake data engineering and AI platform lab focused on Medicaid and healthcare data processing. 