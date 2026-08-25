from snowflake.snowpark.context import get_active_session

from metadata import (
    get_pipeline_config,
    get_validation_rules,
    get_column_mappings
)


# ---------------------------------------------------------
# Get active Snowflake session
# ---------------------------------------------------------

session = get_active_session()


# ---------------------------------------------------------
# Read pipeline configuration
# ---------------------------------------------------------

config = get_pipeline_config(
    session,
    "CLAIMS"
)


# ---------------------------------------------------------
# Display pipeline configuration
# ---------------------------------------------------------

print("Pipeline name :", config["pipeline_name"])
print("Source table  :", config["source_table"])
print("Work table    :", config["work_table"])
print("Target table  :", config["target_table"])
print("Reject table  :", config["reject_table"])
print("Primary key   :", config["primary_key"])
print("Load type     :", config["load_type"])
print("SCD type      :", config["scd_type"])
print("Watermark     :", config["watermark_column"])


# ---------------------------------------------------------
# Read and display validation rules
# ---------------------------------------------------------

print()
print("Validation Rules")
print("----------------")

rules = get_validation_rules(
    session,
    "CLAIMS"
)

for rule in rules:
    print(
        rule["rule_order"],
        rule["column_name"],
        rule["rule_type"],
        rule["reject_reason"]
    )


print()
print("Total rules :", len(rules))

print()
print("Column Mappings")
print("---------------")

mappings = get_column_mappings(
    session,
    "CLAIMS"
)

for mapping in mappings:

    print(
        mapping["mapping_order"],
        mapping["source_column"],
        "->",
        mapping["target_column"],
        "parsed:",
        mapping["use_parsed_column"]
    )


print()
print("Total mappings :", len(mappings))