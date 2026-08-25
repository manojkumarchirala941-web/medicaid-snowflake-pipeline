from snowflake.snowpark.functions import col


CONFIG_TABLE = "MEDICAID_LAB.CONTROL.PIPELINE_CONFIG"
VALIDATION_RULES_TABLE = "MEDICAID_LAB.CONTROL.VALIDATION_RULES"
COLUMN_MAPPINGS_TABLE = "MEDICAID_LAB.CONTROL.COLUMN_MAPPINGS"

# ---------------------------------------------------------
# Read pipeline configuration
# ---------------------------------------------------------

def get_pipeline_config(session, pipeline_name):

    config_rows = (
        session.table(CONFIG_TABLE)
        .filter(
            (col("PIPELINE_NAME") == pipeline_name.upper())
            &
            (col("ACTIVE_FLAG") == True)
        )
        .collect()
    )

    if len(config_rows) == 0:
        raise ValueError(
            f"No active configuration found for pipeline: {pipeline_name}"
        )

    if len(config_rows) > 1:
        raise ValueError(
            f"Multiple active configurations found for pipeline: {pipeline_name}"
        )

    row = config_rows[0]

    return {
        "pipeline_name": row["PIPELINE_NAME"],
        "source_table": row["SOURCE_TABLE"],
        "work_table": row["WORK_TABLE"],
        "target_table": row["TARGET_TABLE"],
        "reject_table": row["REJECT_TABLE"],
        "primary_key": row["PRIMARY_KEY"],
        "load_type": row["LOAD_TYPE"],
        "scd_type": row["SCD_TYPE"],
        "watermark_column": row["WATERMARK_COLUMN"]
    }


# ---------------------------------------------------------
# Read validation rules
# ---------------------------------------------------------

def get_validation_rules(session, pipeline_name):

    rule_rows = (
        session.table(VALIDATION_RULES_TABLE)
        .filter(
            (col("PIPELINE_NAME") == pipeline_name.upper())
            &
            (col("ACTIVE_FLAG") == True)
        )
        .sort(
            col("RULE_ORDER")
        )
        .collect()
    )

    if len(rule_rows) == 0:
        raise ValueError(
            f"No validation rules found for pipeline: {pipeline_name}"
        )

    rules = []

    for row in rule_rows:

        rules.append({
            "rule_id": row["RULE_ID"],
            "rule_order": row["RULE_ORDER"],
            "column_name": row["COLUMN_NAME"],
            "rule_type": row["RULE_TYPE"],
            "target_data_type": row["TARGET_DATA_TYPE"],
            "compare_column": row["COMPARE_COLUMN"],
            "reject_reason": row["REJECT_REASON"]
        })

    return rules

# ---------------------------------------------------------
# Read column mappings
# ---------------------------------------------------------

def get_column_mappings(session, pipeline_name):

    mapping_rows = (
        session.table(COLUMN_MAPPINGS_TABLE)
        .filter(
            (col("PIPELINE_NAME") == pipeline_name.upper())
            &
            (col("ACTIVE_FLAG") == True)
        )
        .sort(
            col("MAPPING_ORDER")
        )
        .collect()
    )

    if len(mapping_rows) == 0:
        raise ValueError(
            f"No column mappings found for pipeline: {pipeline_name}"
        )

    mappings = []

    for row in mapping_rows:

        mappings.append({
            "mapping_id": row["MAPPING_ID"],
            "mapping_order": row["MAPPING_ORDER"],
            "source_column": row["SOURCE_COLUMN"],
            "target_column": row["TARGET_COLUMN"],
            "use_parsed_column": row["USE_PARSED_COLUMN"]
        })

    return mappings

# Read and update batch-processing status for restartability and duplicate protection.

def is_batch_already_processed(
    session,
    pipeline_name,
    batch_id
):
    rows = (
        session.table(
            "MEDICAID_LAB.CONTROL.BATCH_CONTROL"
        )
        .filter(
            (col("PIPELINE_NAME") == pipeline_name.upper())
            &
            (col("BATCH_ID") == batch_id.upper())
            &
            (col("PROCESS_STATUS") == "SUCCESS")
        )
        .limit(1)
        .collect()
    )

    return len(rows) > 0


# Write batch execution status together with reconciliation results.

def write_batch_control(
    session,
    run_id,
    pipeline_name,
    batch_id,
    source_file,
    source_count,
    valid_count,
    reject_count,
    insert_count,
    update_count,
    process_status,
    start_ts,
    end_ts,
    recon_difference,
    recon_status,
    error_message=""
):
    session.create_dataframe(
        [[
            run_id,
            pipeline_name,
            batch_id,
            source_file,
            source_count,
            valid_count,
            reject_count,
            insert_count,
            update_count,
            process_status,
            start_ts,
            end_ts,
            error_message,
            recon_difference,
            recon_status
        ]],
        schema=[
            "RUN_ID",
            "PIPELINE_NAME",
            "BATCH_ID",
            "SOURCE_FILE",
            "SOURCE_COUNT",
            "VALID_COUNT",
            "REJECT_COUNT",
            "INSERT_COUNT",
            "UPDATE_COUNT",
            "PROCESS_STATUS",
            "START_TS",
            "END_TS",
            "ERROR_MESSAGE",
            "RECON_DIFFERENCE",
            "RECON_STATUS"
        ]
    ).write.mode(
        "append"
    ).save_as_table(
        "MEDICAID_LAB.CONTROL.BATCH_CONTROL",
        column_order="name"
    )

    # Reconcile source rows against valid + rejected rows.

def reconcile_counts(
    source_count,
    valid_count,
    reject_count
):
    difference = (
        source_count
        - valid_count
        - reject_count
    )

    reconciliation_status = (
        "MATCHED"
        if difference == 0
        else "MISMATCH"
    )

    return (
        difference,
        reconciliation_status
    )