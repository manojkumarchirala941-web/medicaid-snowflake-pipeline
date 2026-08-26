-- Deploy the synthetic Medicaid policy knowledge base and Cortex Search service without unnecessarily recreating existing objects.

-- Set the deployment session context required for Cortex Search DML and object creation.

USE ROLE MEDICAID_DEPLOY_ROLE;
USE WAREHOUSE MEDICAID_LEARN_WH;
USE DATABASE MEDICAID_LAB;

CREATE TABLE IF NOT EXISTS MEDICAID_LAB.GOLD.MEDICAID_POLICY_CHUNKS (
    CHUNK_ID       VARCHAR NOT NULL,
    DOCUMENT_NAME  VARCHAR,
    TOPIC          VARCHAR,
    POLICY_TEXT    VARCHAR
);

MERGE INTO MEDICAID_LAB.GOLD.MEDICAID_POLICY_CHUNKS T
USING (
    SELECT
        COLUMN1 AS CHUNK_ID,
        COLUMN2 AS DOCUMENT_NAME,
        COLUMN3 AS TOPIC,
        COLUMN4 AS POLICY_TEXT
    FROM VALUES
        ('P001',
         'Synthetic Provider Enrollment Guide',
         'Provider Eligibility',
         'Providers must complete enrollment, submit required identifying information, and satisfy applicable credentialing requirements before participating in the Medicaid program.'),

        ('P002',
         'Synthetic Claims Submission Guide',
         'Claims Submission',
         'Claims must contain required member, provider, service, diagnosis, and billing information. Incomplete or invalid claims may be rejected or denied.'),

        ('P003',
         'Synthetic Member Eligibility Guide',
         'Member Eligibility',
         'Member eligibility should be verified for the date of service before a claim is submitted for Medicaid reimbursement.'),

        ('P004',
         'Synthetic Prior Authorization Guide',
         'Prior Authorization',
         'Certain healthcare services may require prior authorization before the service is provided. Authorization requirements depend on the service and program rules.'),

        ('P005',
         'Synthetic Claims Appeals Guide',
         'Claims Appeals',
         'Providers may submit an appeal when a claim is denied. The appeal should include the claim information and supporting documentation required for review.'),

        ('P006',
         'Synthetic Provider Maintenance Guide',
         'Provider Maintenance',
         'Enrolled providers are responsible for keeping demographic, ownership, contact, and credential information current.'),

        ('P007',
         'Synthetic Claims Payment Guide',
         'Claims Payment',
         'Approved claims are reimbursed according to applicable Medicaid payment rules, allowed amounts, covered services, and other program requirements.'),

        ('P008',
         'Synthetic Program Integrity Guide',
         'Program Integrity',
         'Claims may be reviewed for duplicate billing, unusual utilization patterns, incorrect coding, or other indicators requiring additional review.')
) S
ON T.CHUNK_ID = S.CHUNK_ID

WHEN MATCHED THEN
    UPDATE SET
        T.DOCUMENT_NAME = S.DOCUMENT_NAME,
        T.TOPIC = S.TOPIC,
        T.POLICY_TEXT = S.POLICY_TEXT

WHEN NOT MATCHED THEN
    INSERT (
        CHUNK_ID,
        DOCUMENT_NAME,
        TOPIC,
        POLICY_TEXT
    )
    VALUES (
        S.CHUNK_ID,
        S.DOCUMENT_NAME,
        S.TOPIC,
        S.POLICY_TEXT
    );

CREATE CORTEX SEARCH SERVICE IF NOT EXISTS MEDICAID_LAB.GOLD.MEDICAID_POLICY_SEARCH
    ON POLICY_TEXT
    PRIMARY KEY (CHUNK_ID)
    ATTRIBUTES TOPIC, DOCUMENT_NAME
    WAREHOUSE = MEDICAID_LEARN_WH
    TARGET_LAG = '1 day'
    AUTO_SUSPEND = 1800
    COMMENT = 'Search service over synthetic Medicaid policy content for the lab RAG pipeline.'
AS
SELECT
    CHUNK_ID,
    DOCUMENT_NAME,
    TOPIC,
    POLICY_TEXT
FROM MEDICAID_LAB.GOLD.MEDICAID_POLICY_CHUNKS;