# Snowpark load helpers for rejects, SCD Type 1 Claims, and SCD Type 2 Provider processing.

from snowflake.snowpark.functions import (
    col,
    current_timestamp,
    lit,
    when_matched,
    when_not_matched
)


def clear_existing_claim_rejects(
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

        reject_table = session.table(
            config["reject_table"]
        )

        reject_table.delete(
            col("SOURCE_FILE").isin(
                *source_files
            )
        )


def write_claim_rejects(
    session,
    reject_df,
    config,
    mappings
):

    reject_columns = []

    for mapping in mappings:

        source_column = mapping[
            "source_column"
        ]

        target_column = mapping[
            "target_column"
        ]

        reject_columns.append(
            col(
                source_column
            ).alias(
                target_column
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

    reject_output_df = (
        reject_df.select(
            *reject_columns
        )
    )

    reject_output_df.write.mode(
        "append"
    ).save_as_table(
        config["reject_table"]
    )


def merge_claims(
    session,
    valid_df,
    config,
    mappings
):

    select_columns = []

    for mapping in mappings:

        source_column = mapping[
            "source_column"
        ]

        target_column = mapping[
            "target_column"
        ]

        use_parsed = mapping[
            "use_parsed_column"
        ]

        if use_parsed:

            dataframe_column = (
                source_column
                + "_PARSED"
            )

        else:

            dataframe_column = (
                source_column
            )

        select_columns.append(
            col(
                dataframe_column
            ).alias(
                target_column
            )
        )

    source_df = valid_df.select(
        *select_columns
    )

    target = session.table(
        config["target_table"]
    )

    primary_key = config[
        "primary_key"
    ]

    watermark_column = config[
        "watermark_column"
    ]

    update_assignments = {}

    for mapping in mappings:

        target_column = mapping[
            "target_column"
        ]

        if target_column != primary_key:

            update_assignments[
                target_column
            ] = source_df[
                target_column
            ]

    update_assignments[
        "SILVER_LOAD_TS"
    ] = current_timestamp()

    insert_assignments = {}

    for mapping in mappings:

        target_column = mapping[
            "target_column"
        ]

        insert_assignments[
            target_column
        ] = source_df[
            target_column
        ]

    insert_assignments[
        "SILVER_LOAD_TS"
    ] = current_timestamp()

    merge_result = target.merge(
        source_df,

        target[
            primary_key
        ]
        ==
        source_df[
            primary_key
        ],

        [
            when_matched(
                target[
                    watermark_column
                ].is_null()
                |
                (
                    source_df[
                        watermark_column
                    ]
                    >
                    target[
                        watermark_column
                    ]
                )
            ).update(
                update_assignments
            ),

            when_not_matched().insert(
                insert_assignments
            )
        ]
    )

    return (
        merge_result.rows_inserted,
        merge_result.rows_updated
    )


def merge_type2(
    session,
    valid_df,
    config,
    mappings
):

    target_table = config["target_table"]
    primary_key = config["primary_key"]
    watermark_column = config["watermark_column"]

    target = session.table(
        target_table
    )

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
                    f"{source_column}_PARSED"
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
                col(
                    column_name
                )
                for column_name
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
                col(
                    column_name
                )
                for column_name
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
            col(
                primary_key
            )
        )
        .with_column(
            "SCD_ACTION",
            lit(
                "EXPIRE"
            )
        )
    )

    changed_for_insert = (
        changed_df
        .with_column(
            "MERGE_KEY",
            lit(
                None
            ).cast(
                "VARCHAR"
            )
        )
        .with_column(
            "SCD_ACTION",
            lit(
                "INSERT"
            )
        )
    )

    new_for_insert = (
        new_df
        .with_column(
            "MERGE_KEY",
            lit(
                None
            ).cast(
                "VARCHAR"
            )
        )
        .with_column(
            "SCD_ACTION",
            lit(
                "INSERT"
            )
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
            lit(
                False
            ),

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
    ] = lit(
        None
    )

    insert_assignments[
        "CURRENT_FLAG"
    ] = lit(
        True
    )

    insert_assignments[
        "SILVER_LOAD_TS"
    ] = current_timestamp()

    merge_result = target.merge(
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
            lit(
                True
            )
        ),

        [
            when_matched(
                staged_df[
                    "SCD_ACTION"
                ]
                ==
                lit(
                    "EXPIRE"
                )
            ).update(
                update_assignments
            ),

            when_not_matched(
                staged_df[
                    "SCD_ACTION"
                ]
                ==
                lit(
                    "INSERT"
                )
            ).insert(
                insert_assignments
            )
        ]
    )

    return (
        new_count + changed_count,
        changed_count
    )