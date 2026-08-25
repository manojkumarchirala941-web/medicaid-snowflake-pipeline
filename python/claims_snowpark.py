# Run the metadata-driven incremental pipeline with SCD1/SCD2 processing, audit logging, and duplicate-batch protection.

import uuid
from datetime import datetime

from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.functions import col

from metadata import (
    get_pipeline_config,
    get_validation_rules,
    get_column_mappings,
    is_batch_already_processed,
    write_batch_control,
    reconcile_counts,
)

from claims_validation import validate_claims

from claims_load import (
    clear_existing_claim_rejects,
    write_claim_rejects,
    merge_claims,
    merge_type2
)

from audit import write_audit_record


session = get_active_session()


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


run_id = str(uuid.uuid4())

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
duplicate_batch = False


try:

    claims_df = session.table(
        config["work_table"]
    )

    source_count = claims_df.count()

    if source_count == 0:
        raise ValueError(
            "No records found in incremental work table."
        )


    source_files = [
        row["SOURCE_FILE"]
        for row in (
            claims_df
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


    source_file = source_files[0]

    batch_id = (
        source_file
        .split("/")[-1]
        .replace(".csv.gz", "")
        .upper()
    )


    if is_batch_already_processed(
        session,
        config["pipeline_name"],
        batch_id
    ):
        duplicate_batch = True

        raise ValueError(
            f"Batch already processed successfully: {batch_id}"
        )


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


    valid_count = valid_df.count()
    reject_count = reject_df.count()

        # Reconcile source rows against valid + rejected rows.
    
    reconciliation_difference, reconciliation_status = reconcile_counts(
        source_count,
        valid_count,
        reject_count
    )
    # Stop processing if source count does not equal valid + rejected count.
    
    if reconciliation_status == "MISMATCH":
        raise ValueError(
            f"Reconciliation failed. Difference: {reconciliation_difference}"
        )

    print("Pipeline      :", config["pipeline_name"])
    print("Work table    :", config["work_table"])
    print("Target table  :", config["target_table"])
    print("Reject table  :", config["reject_table"])
    print("Primary key   :", config["primary_key"])
    print("Load type     :", config["load_type"])
    print("SCD type      :", config["scd_type"])
    print("Rules loaded  :", len(rules))
    print("Mappings      :", len(mappings))

    print()

    print("Run ID        :", run_id)
    print("Batch ID      :", batch_id)
    print("Source count  :", source_count)
    print("Valid count   :", valid_count)
    print("Reject count  :", reject_count)
    print("Recon difference :", reconciliation_difference)
    print("Recon status     :", reconciliation_status)



    session.sql(
        "BEGIN"
    ).collect()


    clear_existing_claim_rejects(
        session,
        claims_df,
        config
    )


    write_claim_rejects(
        session,
        reject_df,
        config,
        mappings
    )


    scd_type = config["scd_type"]


    if scd_type == "TYPE_1":

        insert_count, update_count = merge_claims(
            session,
            valid_df,
            config,
            mappings
        )


    elif scd_type == "TYPE_2":

        insert_count, update_count = merge_type2(
            session,
            valid_df,
            config,
            mappings
        )


    else:

        raise ValueError(
            f"Unsupported SCD type: {scd_type}"
        )


    session.sql(
        "COMMIT"
    ).collect()


    end_ts = datetime.now()


    write_audit_record(
        session=session,
        run_id=run_id,
        pipeline_name=pipeline_name,
        batch_id=batch_id,
        start_ts=start_ts,
        end_ts=end_ts,
        source_count=source_count,
        valid_count=valid_count,
        reject_count=reject_count,
        insert_count=insert_count,
        update_count=update_count,
        status="SUCCESS",
        error_message=""
    )


    write_batch_control(
        session=session,
        run_id=run_id,
        pipeline_name=config["pipeline_name"],
        batch_id=batch_id,
        source_file=source_file,
        source_count=source_count,
        valid_count=valid_count,
        reject_count=reject_count,
        insert_count=insert_count,
        update_count=update_count,
        process_status="SUCCESS",
        start_ts=start_ts,
        end_ts=end_ts,
        recon_difference=reconciliation_difference,
        recon_status=reconciliation_status,
        error_message=""
    )


    print()
    print("Pipeline completed successfully.")
    print("Rows inserted :", insert_count)
    print("Rows updated  :", update_count)
    print("Rows rejected :", reject_count)


except Exception as e:

    try:

        session.sql(
            "ROLLBACK"
        ).collect()

    except Exception:

        pass


    end_ts = datetime.now()


    if duplicate_batch:

        print()
        print(
            f"Batch skipped: {batch_id} was already processed successfully."
        )


    else:

        try:

            write_audit_record(
                session=session,
                run_id=run_id,
                pipeline_name=pipeline_name,
                batch_id=batch_id or "UNKNOWN",
                start_ts=start_ts,
                end_ts=end_ts,
                source_count=source_count,
                valid_count=valid_count,
                reject_count=reject_count,
                insert_count=insert_count,
                update_count=update_count,
                status="FAILED",
                error_message=str(e)
            )


            write_batch_control(
                session=session,
                run_id=run_id,
                pipeline_name=config["pipeline_name"],
                batch_id=batch_id or "UNKNOWN",
                source_file=source_file or "UNKNOWN",
                source_count=source_count,
                valid_count=valid_count,
                reject_count=reject_count,
                insert_count=insert_count,
                update_count=update_count,
                process_status="FAILED",
                start_ts=start_ts,
                end_ts=end_ts,
                recon_difference=(
                    reconciliation_difference
                    if "reconciliation_difference" in locals()
                    else None
                ),
                recon_status=(
                    reconciliation_status
                    if "reconciliation_status" in locals()
                    else "NOT_RUN"
                ),
                error_message=str(e)
            )


        except Exception as audit_error:

            print(
                "Audit logging also failed:",
                audit_error
            )


        raise