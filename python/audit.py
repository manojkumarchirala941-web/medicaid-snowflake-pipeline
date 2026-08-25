from datetime import datetime


AUDIT_TABLE = "MEDICAID_LAB.CONTROL.PIPELINE_AUDIT"


def write_audit_record(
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
    error_message=""
):

    created_ts = datetime.now()

    audit_df = session.create_dataframe(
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
            error_message,
            created_ts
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
            "ERROR_MESSAGE",
            "CREATED_TS"
        ]
    )

    audit_df.write.mode("append").save_as_table(
        AUDIT_TABLE
    )