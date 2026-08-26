-- Create the first Medicaid claims semantic view for Cortex Analyst.

CREATE OR REPLACE SEMANTIC VIEW MEDICAID_LAB.GOLD.CLAIMS_ANALYTICS_SV

TABLES (
    specialty_claims AS MEDICAID_LAB.GOLD.CLAIMS_BY_SPECIALTY_VW
        WITH SYNONYMS = ('claims by specialty', 'specialty claims')
        COMMENT = 'Aggregated Medicaid claims metrics by provider specialty.'
)

DIMENSIONS (
    specialty_claims.specialty_code
        AS specialty_claims.SPECIALTY_CODE
        WITH SYNONYMS = ('provider specialty', 'specialty')
        COMMENT = 'Provider specialty code.'
)

METRICS (
    specialty_claims.claim_count
        AS SUM(specialty_claims.CLAIM_COUNT)
        WITH SYNONYMS = ('claims', 'number of claims')
        COMMENT = 'Total number of claims.',

    specialty_claims.total_billed_amount
        AS SUM(specialty_claims.TOTAL_BILLED_AMOUNT)
        WITH SYNONYMS = ('billed amount', 'total billed')
        COMMENT = 'Total billed amount.',

    specialty_claims.total_allowed_amount
        AS SUM(specialty_claims.TOTAL_ALLOWED_AMOUNT)
        WITH SYNONYMS = ('allowed amount', 'total allowed')
        COMMENT = 'Total allowed amount.',

    specialty_claims.total_paid_amount
        AS SUM(specialty_claims.TOTAL_PAID_AMOUNT)
        WITH SYNONYMS = ('paid amount', 'total paid')
        COMMENT = 'Total paid amount.'
)

COMMENT = 'Semantic view for Medicaid claims analytics by provider specialty.';