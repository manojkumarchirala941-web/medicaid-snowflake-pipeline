from snowflake.snowpark.functions import (
    col,
    trim,
    when,
    lit,
    sql_expr
)


# ---------------------------------------------------------
# Generic metadata-driven validation engine
# ---------------------------------------------------------

def validate_claims(claims_df, rules):

    validated_df = claims_df

    # Keeps track of converted columns such as:
    # SERVICE_FROM_DATE -> SERVICE_FROM_DATE_PARSED
    parsed_columns = {}


    # -----------------------------------------------------
    # 1. Build parsed columns for TYPE_CHECK rules
    # -----------------------------------------------------

    for rule in rules:

        if rule["rule_type"] == "TYPE_CHECK":

            column_name = rule["column_name"]
            target_type = rule["target_data_type"]

            parsed_column = (
                column_name
                + "_PARSED"
            )

            validated_df = validated_df.with_column(
                parsed_column,

                sql_expr(
                    f'TRY_CAST("{column_name}" AS {target_type})'
                )
            )

            parsed_columns[column_name] = parsed_column


    # -----------------------------------------------------
    # 2. Start with no rejection reason
    # -----------------------------------------------------

    validated_df = validated_df.with_column(
        "REJECT_REASON",
        lit(None)
    )


    # -----------------------------------------------------
    # 3. Apply rules in metadata RULE_ORDER
    # -----------------------------------------------------

    for rule in rules:

        rule_type = rule["rule_type"]
        column_name = rule["column_name"]
        reject_reason = rule["reject_reason"]


        # -------------------------------------------------
        # REQUIRED
        # -------------------------------------------------

        if rule_type == "REQUIRED":

            failure_condition = (
                col(column_name).is_null()
                |
                (trim(col(column_name)) == "")
            )


        # -------------------------------------------------
        # TYPE_CHECK
        # -------------------------------------------------

        elif rule_type == "TYPE_CHECK":

            parsed_column = parsed_columns[
                column_name
            ]

            failure_condition = (
                col(parsed_column).is_null()
            )


        # -------------------------------------------------
        # GREATER_EQUAL
        #
        # Example:
        # SERVICE_TO_DATE >= SERVICE_FROM_DATE
        # -------------------------------------------------

        elif rule_type == "GREATER_EQUAL":

            compare_column = rule[
                "compare_column"
            ]

            left_column = parsed_columns.get(
                column_name,
                column_name
            )

            right_column = parsed_columns.get(
                compare_column,
                compare_column
            )

            failure_condition = (
                col(left_column).is_not_null()
                &
                col(right_column).is_not_null()
                &
                (
                    col(left_column)
                    <
                    col(right_column)
                )
            )


        else:

            raise ValueError(
                f"Unsupported validation rule type: {rule_type}"
            )


        # -------------------------------------------------
        # Preserve the FIRST failure based on RULE_ORDER
        # -------------------------------------------------

        validated_df = validated_df.with_column(
            "REJECT_REASON",

            when(
                col("REJECT_REASON").is_null()
                &
                failure_condition,

                lit(reject_reason)
            )

            .otherwise(
                col("REJECT_REASON")
            )
        )


    return validated_df