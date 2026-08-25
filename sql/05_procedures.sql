-- STEP 1: Set procedure deployment context.

USE WAREHOUSE MEDICAID_LEARN_WH;
USE DATABASE MEDICAID_LAB;
USE SCHEMA CONTROL;


-- STEP 2: Create the final Provider metadata-driven SCD Type 2 processing procedure.

CREATE OR REPLACE PROCEDURE MEDICAID_LAB.CONTROL.PROVIDER_PROCESS_SP()
RETURNS VARCHAR
LANGUAGE PYTHON
RUNTIME_VERSION = '3.12'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'main'
AS
$$
import uuid
from datetime import datetime

from snowflake.snowpark.functions import (
    col,
    lit,
    current_timestamp,
    sql_expr,
    when,
    when_matched,
    when_not_matched
)


def get_pipeline_config(session, pipeline_name):

    rows = (
        session.table(
            "MEDICAID_LAB.CONTROL.PIPELINE_CONFIG"
        )
        .filter(
            (col("PIPELINE_NAME") == pipeline_name.upper())
            &
            (col("ACTIVE_FLAG") == True)
        )
        .collect()
    )

    if len(rows) != 1:
        raise ValueError(
            f"Expected exactly one active config for {pipeline_name}, found {len(rows)}"
        )

    row = rows[0]

    return {
        "pipeline_name": row["PIPELINE_NAME"],
        "work_table": row["WORK_TABLE"],
        "target_table": row["TARGET_TABLE"],
        "reject_table": row["REJECT_TABLE"],
        "primary_key": row["PRIMARY_KEY"],
        "load_type": row["LOAD_TYPE"],
        "scd_type": row["SCD_TYPE"],
        "watermark_column": row["WATERMARK_COLUMN"]
    }


def get_validation_rules(session, pipeline_name):

    rows = (
        session.table(
            "MEDICAID_LAB.CONTROL.VALIDATION_RULES"
        )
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

    rules = []

    for row in rows:

        rules.append({
            "column_name": row["COLUMN_NAME"],
            "rule_type": row["RULE_TYPE"],
            "target_data_type": row["TARGET_DATA_TYPE"],
            "reject_reason": row["REJECT_REASON"]
        })

    return rules


def get_column_mappings(session, pipeline_name):

    rows = (
        session.table(
            "MEDICAID_LAB.CONTROL.COLUMN_MAPPINGS"
        )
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

    mappings = []

    for row in rows:

        mappings.append({
            "source_column": row["SOURCE_COLUMN"],
            "target_column": row["TARGET_COLUMN"],
            "use_parsed_column": row["USE_PARSED_COLUMN"]
        })

    return mappings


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

    status = (
        "MATCHED"
        if difference == 0
        else "MISMATCH"
    )

    return difference, status


def validate_provider(
    provider_df,
    rules
):

    validated_df = provider_df

    for rule in rules:

        column_name = rule["column_name"]
        rule_type = rule["rule_type"]
        target_data_type = rule["target_data_type"]

        if (
            rule_type == "TYPE_CHECK"
            and target_data_type
        ):

            parsed_column = (
                column_name
                + "_PARSED"
            )

            validated_df = (
                validated_df
                .with_column(
                    parsed_column,
                    sql_expr(
                        f"TRY_CAST({column_name} AS {target_data_type})"
                    )
                )
            )

    validated_df = (
        validated_df
        .with_column(
            "REJECT_REASON",
            lit(None).cast("VARCHAR")
        )
    )

    for rule in rules:

        column_name = rule["column_name"]
        rule_type = rule["rule_type"]
        reject_reason = rule["reject_reason"]

        if rule_type == "REQUIRED":

            failure_condition = (
                col(column_name).is_null()
                |
                (col(column_name) == lit(""))
            )

        elif rule_type == "TYPE_CHECK":

            parsed_column = (
                column_name
                + "_PARSED"
            )

            failure_condition = (
                col(column_name).is_not_null()
                &
                col(parsed_column).is_null()
            )

        else:

            continue

        validated_df = (
            validated_df
            .with_column(
                "REJECT_REASON",
                when(
                    col("REJECT_REASON").is_not_null(),
                    col("REJECT_REASON")
                )
                .when(
                    failure_condition,
                    lit(reject_reason)
                )
                .otherwise(
                    lit(None).cast("VARCHAR")
                )
            )
        )

    return validated_df


def clear_existing_rejects(
    session,
    batch_df,
    config
):

    source_files = [
        row["SOURCE_FILE"]
        for row in (
            batch_df
            .select("SOURCE_FILE")
            .distinct()
            .collect()
        )
        if row["SOURCE_FILE"] is not None
    ]

    if source_files:

        session.table(
            config["reject_table"]
        ).delete(
            col("SOURCE_FILE").isin(
                *source_files
            )
        )


def write_rejects(
    reject_df,
    config,
    mappings
):

    reject_columns = []

    for mapping in mappings:

        reject_columns.append(
            col(
                mapping["source_column"]
            ).alias(
                mapping["target_column"]
            )
        )

    reject_columns.append(
        col("REJECT_REASON")
    )

    reject_columns.append(
        current_timestamp().alias(
            "REJECT_TS"
        )
    )

    (
        reject_df
        .select(
            *reject_columns
        )
        .write
        .mode("append")
        .save_as_table(
            config["reject_table"]
        )
    )


def merge_type2(
    session,
    valid_df,
    config,
    mappings
):

    target = session.table(
        config["target_table"]
    )

    primary_key = config[
        "primary_key"
    ]

    watermark_column = config[
        "watermark_column"
    ]

    select_columns = []

    for mapping in mappings:

        source_column = mapping[
            "source_column"
        ]

        target_column = mapping[
            "target_column"
        ]

        if mapping[
            "use_parsed_column"
        ]:

            select_columns.append(
                col(
                    source_column
                    + "_PARSED"
                ).alias(
                    target_column
                )
            )

        else:

            select_columns.append(
                col(
                    source_column
                ).alias(
                    target_column
                )
            )

    source_df = valid_df.select(
        *select_columns
    )

    current_target = (
        target
        .filter(
            col("CURRENT_FLAG")
            ==
            lit(True)
        )
    )

    target_lookup = (
        current_target
        .select(
            col(
                primary_key
            ).alias(
                "TGT_PRIMARY_KEY"
            ),

            col(
                watermark_column
            ).alias(
                "TGT_WATERMARK"
            )
        )
    )

    joined_df = (
        source_df
        .join(
            target_lookup,

            source_df[
                primary_key
            ]
            ==
            target_lookup[
                "TGT_PRIMARY_KEY"
            ],

            "left"
        )
    )

    source_column_names = [
        mapping[
            "target_column"
        ]
        for mapping in mappings
    ]

    new_df = (
        joined_df
        .filter(
            col(
                "TGT_PRIMARY_KEY"
            ).is_null()
        )
        .select(
            *[
                col(name)
                for name
                in source_column_names
            ]
        )
    )

    changed_df = (
        joined_df
        .filter(
            col(
                "TGT_PRIMARY_KEY"
            ).is_not_null()
            &
            (
                col(
                    watermark_column
                )
                >
                col(
                    "TGT_WATERMARK"
                )
            )
        )
        .select(
            *[
                col(name)
                for name
                in source_column_names
            ]
        )
    )

    new_count = new_df.count()
    changed_count = changed_df.count()

    changed_for_update = (
        changed_df
        .with_column(
            "MERGE_KEY",
            col(primary_key)
        )
        .with_column(
            "SCD_ACTION",
            lit("EXPIRE")
        )
    )

    changed_for_insert = (
        changed_df
        .with_column(
            "MERGE_KEY",
            lit(None).cast("VARCHAR")
        )
        .with_column(
            "SCD_ACTION",
            lit("INSERT")
        )
    )

    new_for_insert = (
        new_df
        .with_column(
            "MERGE_KEY",
            lit(None).cast("VARCHAR")
        )
        .with_column(
            "SCD_ACTION",
            lit("INSERT")
        )
    )

    staged_df = (
        changed_for_update
        .union_all(
            changed_for_insert
        )
        .union_all(
            new_for_insert
        )
    )

    update_assignments = {
        "CURRENT_FLAG":
            lit(False),

        "EFFECTIVE_TO_TS":
            staged_df[
                watermark_column
            ],

        "SILVER_LOAD_TS":
            current_timestamp()
    }

    insert_assignments = {}

    for mapping in mappings:

        target_column = mapping[
            "target_column"
        ]

        insert_assignments[
            target_column
        ] = staged_df[
            target_column
        ]

    insert_assignments[
        "EFFECTIVE_FROM_TS"
    ] = staged_df[
        watermark_column
    ]

    insert_assignments[
        "EFFECTIVE_TO_TS"
    ] = lit(None)

    insert_assignments[
        "CURRENT_FLAG"
    ] = lit(True)

    insert_assignments[
        "SILVER_LOAD_TS"
    ] = current_timestamp()

    target.merge(
        staged_df,

        (
            target[
                primary_key
            ]
            ==
            staged_df[
                "MERGE_KEY"
            ]
        )
        &
        (
            target[
                "CURRENT_FLAG"
            ]
            ==
            lit(True)
        ),

        [
            when_matched(
                staged_df[
                    "SCD_ACTION"
                ]
                ==
                lit("EXPIRE")
            ).update(
                update_assignments
            ),

            when_not_matched(
                staged_df[
                    "SCD_ACTION"
                ]
                ==
                lit("INSERT")
            ).insert(
                insert_assignments
            )
        ]
    )

    return (
        new_count + changed_count,
        changed_count
    )


def write_audit(
    session,
    run_id,
    pipeline_name,
    batch_id,
    start_ts,
    end_ts,
    source_count,
    valid_count,
    reject_count,
    insert_count,
    update_count,
    status,
    error_message
):

    session.create_dataframe(
        [[
            run_id,
            pipeline_name,
            batch_id,
            start_ts,
            end_ts,
            source_count,
            valid_count,
            reject_count,
            insert_count,
            update_count,
            status,
            error_message
        ]],
        schema=[
            "RUN_ID",
            "PIPELINE_NAME",
            "BATCH_ID",
            "START_TS",
            "END_TS",
            "SOURCE_COUNT",
            "VALID_COUNT",
            "REJECT_COUNT",
            "INSERT_COUNT",
            "UPDATE_COUNT",
            "STATUS",
            "ERROR_MESSAGE"
        ]
    ).write.mode(
        "append"
    ).save_as_table(
        "MEDICAID_LAB.CONTROL.PIPELINE_AUDIT",
        column_order="name"
    )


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
    error_message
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


def main(session):

    config = get_pipeline_config(
        session,
        "PROVIDER"
    )

    rules = get_validation_rules(
        session,
        "PROVIDER"
    )

    mappings = get_column_mappings(
        session,
        "PROVIDER"
    )

    run_id = str(
        uuid.uuid4()
    )

    pipeline_name = (
        config["pipeline_name"]
        + "_INCREMENTAL_PIPELINE"
    )

    start_ts = datetime.now()

    source_count = 0
    valid_count = 0
    reject_count = 0
    insert_count = 0
    update_count = 0

    batch_id = None
    source_file = None

    recon_difference = None
    recon_status = "NOT_RUN"

    try:

        provider_df = session.table(
            config["work_table"]
        )

        source_count = (
            provider_df.count()
        )

        if source_count == 0:

            return (
                "NO_DATA: Provider work table is empty."
            )

        source_files = [
            row["SOURCE_FILE"]
            for row in (
                provider_df
                .select("SOURCE_FILE")
                .distinct()
                .collect()
            )
            if row["SOURCE_FILE"] is not None
        ]

        if len(source_files) != 1:

            raise ValueError(
                f"Expected exactly 1 source file, found {len(source_files)}"
            )

        source_file = (
            source_files[0]
        )

        batch_id = (
            source_file
            .split("/")[-1]
            .replace(
                ".csv.gz",
                ""
            )
            .upper()
        )

        if is_batch_already_processed(
            session,
            config["pipeline_name"],
            batch_id
        ):

            return (
                f"SKIPPED: {batch_id} was already processed successfully."
            )

        validated_df = (
            validate_provider(
                provider_df,
                rules
            )
        )

        valid_df = (
            validated_df
            .filter(
                col(
                    "REJECT_REASON"
                ).is_null()
            )
        )

        reject_df = (
            validated_df
            .filter(
                col(
                    "REJECT_REASON"
                ).is_not_null()
            )
        )

        valid_count = (
            valid_df.count()
        )

        reject_count = (
            reject_df.count()
        )

        (
            recon_difference,
            recon_status
        ) = reconcile_counts(
            source_count,
            valid_count,
            reject_count
        )

       #Handle success and failure paths with correct transaction boundaries.

        if recon_status == "MISMATCH":

            raise ValueError(
                f"Reconciliation failed. Difference: {recon_difference}"
            )

        session.sql(
            "BEGIN"
        ).collect()

        clear_existing_rejects(
            session,
            provider_df,
            config
        )

        write_rejects(
            reject_df,
            config,
            mappings
        )

        
        (
            insert_count,
            update_count
        ) = merge_type2(
            session,
            valid_df,
            config,
            mappings
        )
        
        
        
        end_ts = (
            datetime.now()
        )

        write_audit(
            session,
            run_id,
            pipeline_name,
            batch_id,
            start_ts,
            end_ts,
            source_count,
            valid_count,
            reject_count,
            insert_count,
            update_count,
            "SUCCESS",
            ""
        )

        write_batch_control(
            session,
            run_id,
            config["pipeline_name"],
            batch_id,
            source_file,
            source_count,
            valid_count,
            reject_count,
            insert_count,
            update_count,
            "SUCCESS",
            start_ts,
            end_ts,
            recon_difference,
            recon_status,
            ""
        )

        session.sql(
            "COMMIT"
        ).collect()

        return (
            f"SUCCESS: {batch_id} | "
            f"source={source_count}, "
            f"valid={valid_count}, "
            f"reject={reject_count}, "
            f"insert={insert_count}, "
            f"update={update_count}, "
            f"recon={recon_status}"
        )

    except Exception as e:

        try:

            session.sql(
                "ROLLBACK"
            ).collect()

        except Exception:

            pass

        end_ts = (
            datetime.now()
        )

        try:

            write_audit(
                session,
                run_id,
                pipeline_name,
                batch_id or "UNKNOWN",
                start_ts,
                end_ts,
                source_count,
                valid_count,
                reject_count,
                insert_count,
                update_count,
                "FAILED",
                str(e)
            )

            write_batch_control(
                session,
                run_id,
                config["pipeline_name"],
                batch_id or "UNKNOWN",
                source_file or "UNKNOWN",
                source_count,
                valid_count,
                reject_count,
                insert_count,
                update_count,
                "FAILED",
                start_ts,
                end_ts,
                recon_difference,
                recon_status,
                str(e)
            )

        except Exception:

            pass

        raise
$$;


-- VERIFY 1: Confirm the Provider processing procedure exists.

SELECT
    PROCEDURE_SCHEMA,
    PROCEDURE_NAME,
    ARGUMENT_SIGNATURE
FROM MEDICAID_LAB.INFORMATION_SCHEMA.PROCEDURES
WHERE PROCEDURE_SCHEMA = 'CONTROL'
  AND PROCEDURE_NAME = 'PROVIDER_PROCESS_SP';


-- VERIFY 2: Confirm only the expected Provider processing procedure is present.

SHOW PROCEDURES LIKE 'PROVIDER_PROCESS_SP'
IN SCHEMA MEDICAID_LAB.CONTROL;