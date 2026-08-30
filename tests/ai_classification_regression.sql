-- Regression-test AI_CLASSIFY against controlled Medicaid scenarios and compare predicted categories with expected categories.

USE ROLE MEDICAID_DEPLOY_ROLE;
USE WAREHOUSE MEDICAID_LEARN_WH;
USE DATABASE MEDICAID_LAB;

WITH TEST_CASES AS (
    SELECT * FROM VALUES
        (1, 'A physician submitted an NPI and credentialing documents for enrollment.', 'Provider Enrollment'),
        (2, 'The member coverage must be confirmed for the date of service.', 'Eligibility'),
        (3, 'The claim contains an invalid procedure code and needs correction.', 'Claims'),
        (4, 'This service requires approval before treatment is performed.', 'Prior Authorization'),
        (5, 'The provider is challenging a denied claim and requesting review.', 'Appeals'),
        (6, 'Duplicate billing was detected and the claims require an audit.', 'Program Integrity'),
        (7, 'Please replace the printer toner in the conference room.', 'Other'),
        (8, 'The provider changed its ownership and needs to update enrollment records.', 'Provider Enrollment')
    AS T(TEST_ID, MESSAGE_TEXT, EXPECTED_CATEGORY)
),

PREDICTIONS AS (
    SELECT
        TEST_ID,
        MESSAGE_TEXT,
        EXPECTED_CATEGORY,
        AI_CLASSIFY(
            MESSAGE_TEXT,
            [
                {
                    'label': 'Provider Enrollment',
                    'description': 'Provider enrollment, credentialing, demographics, ownership, NPI, or enrollment status.'
                },
                {
                    'label': 'Claims',
                    'description': 'Claim submission, billing, coding, adjudication, payment, rejection, or resubmission.'
                },
                {
                    'label': 'Eligibility',
                    'description': 'Member eligibility, coverage status, benefits, or eligibility verification.'
                },
                {
                    'label': 'Prior Authorization',
                    'description': 'Requests or requirements for authorization before a Medicaid service is provided.'
                },
                {
                    'label': 'Appeals',
                    'description': 'Disputes or review requests related to denied Medicaid claims.'
                },
                {
                    'label': 'Program Integrity',
                    'description': 'Duplicate billing, suspicious utilization, audit, fraud, waste, abuse, or compliance review.'
                },
                {
                    'label': 'Other',
                    'description': 'Content unrelated to Medicaid operational processing or that does not clearly match another category.'
                }
            ],
            {
                'task_description': 'Classify the message into the single best category. Use Other when it does not clearly belong to a Medicaid operational category.',
                'output_mode': 'single'
            }
        ):labels[0]::VARCHAR AS PREDICTED_CATEGORY
    FROM TEST_CASES
),

RESULTS AS (
    SELECT
        TEST_ID,
        EXPECTED_CATEGORY,
        PREDICTED_CATEGORY,
        CASE
            WHEN EXPECTED_CATEGORY = PREDICTED_CATEGORY THEN 'PASS'
            ELSE 'FAIL'
        END AS TEST_RESULT
    FROM PREDICTIONS
)

SELECT
    TEST_ID,
    EXPECTED_CATEGORY,
    PREDICTED_CATEGORY,
    TEST_RESULT
FROM RESULTS
ORDER BY TEST_ID;