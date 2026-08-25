from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.functions import col

from metadata import (
    get_pipeline_config,
    get_validation_rules
)

from claims_validation import validate_claims


# ---------------------------------------------------------
# Get Snowflake session
# ---------------------------------------------------------

session = get_active_session()


# ---------------------------------------------------------
# Read metadata
# ---------------------------------------------------------

config = get_pipeline_config(
    session,
    "CLAIMS"
)

rules = get_validation_rules(
    session,
    "CLAIMS"
)


# ---------------------------------------------------------
# Read current work batch
# ---------------------------------------------------------

claims_df = session.table(
    config["work_table"]
)


# ---------------------------------------------------------
# Run metadata-driven validation
# ---------------------------------------------------------

validated_df = validate_claims(
    claims_df,
    rules
)


valid_df = validated_df.filter(
    col("REJECT_REASON").is_null()
)

reject_df = validated_df.filter(
    col("REJECT_REASON").is_not_null()
)


# ---------------------------------------------------------
# Display results
# ---------------------------------------------------------

print("Pipeline      :", config["pipeline_name"])
print("Rules loaded  :", len(rules))
print("Source count  :", validated_df.count())
print("Valid count   :", valid_df.count())
print("Reject count  :", reject_df.count())

print()
print("Reject reasons")
print("--------------")

reject_df.group_by(
    "REJECT_REASON"
).count().show()