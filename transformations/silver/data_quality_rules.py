
from pyspark.sql import functions as F


# ============================================================
# SUPPLYCHAIN360 AWS - SILVER DATA QUALITY RULES
# ============================================================

def apply_quality_rules(df, dataset_name, primary_key):
    """
    Apply dataset-specific data quality validation.

    Returns:
        valid_df      : Records eligible for Silver
        quarantine_df : Invalid records with rejection reasons
    """

    rules = []

    # --------------------------------------------------------
    # 1. REQUIRED FIELD VALIDATION
    # --------------------------------------------------------

    required_fields = {
        "suppliers": [
            "supplier_id",
            "supplier_name",
            "country",
            "supplier_rating",
            "registration_date"
        ],

        "products": [
            "product_id",
            "product_name",
            "category",
            "unit_cost",
            "reorder_level"
        ],

        "warehouses": [
            "warehouse_id",
            "warehouse_name",
            "city",
            "country",
            "capacity"
        ],

        "purchase_orders": [
            "po_id",
            "supplier_id",
            "product_id",
            "quantity",
            "unit_price",
            "order_date",
            "expected_date"
        ],

        "inventory": [
            "inventory_id",
            "warehouse_id",
            "product_id",
            "available_quantity",
            "reserved_quantity",
            "stock_on_hand"
        ],

        "shipments": [
            "shipment_id",
            "po_id",
            "carrier",
            "origin",
            "destination",
            "shipment_status",
            "dispatch_date"
        ],

        "shipment_events": [
            "event_id",
            "shipment_id",
            "event_type",
            "event_timestamp",
            "location"
        ]
    }

    for field in required_fields[dataset_name]:

        column = F.col(field)

        if field in df.columns:

            if df.schema[field].dataType.simpleString() == "string":

                condition = (
                    column.isNull() |
                    (F.trim(column) == "")
                )

            else:
                condition = column.isNull()

            rules.append((
                f"MISSING_REQUIRED_FIELD_{field.upper()}",
                condition
            ))

    # --------------------------------------------------------
    # 2. PRIMARY KEY VALIDATION
    # --------------------------------------------------------

    primary_key_condition = (
        F.col(primary_key).isNull() |
        (F.trim(F.col(primary_key)) == "")
    )

    rules.append((
        "MISSING_PRIMARY_KEY",
        primary_key_condition
    ))

    # --------------------------------------------------------
    # 3. SUPPLIER VALIDATION
    # --------------------------------------------------------

    if dataset_name == "suppliers":

        rules.append((
            "INVALID_SUPPLIER_RATING",
            F.col("supplier_rating").isNotNull() &
            (
                (F.col("supplier_rating") < 0) |
                (F.col("supplier_rating") > 5)
            )
        ))

        rules.append((
            "INVALID_REGISTRATION_DATE",
            F.col("registration_date").isNotNull() &
            (
                F.trim(F.col("registration_date")) != ""
            ) &
            F.try_to_timestamp(
                F.col("registration_date"),
                F.lit("yyyy-MM-dd")
            ).isNull()
        ))

    # --------------------------------------------------------
    # 4. PRODUCT VALIDATION
    # --------------------------------------------------------

    elif dataset_name == "products":

        rules.extend([

            (
                "INVALID_UNIT_COST",
                F.col("unit_cost").isNotNull() &
                (F.col("unit_cost") <= 0)
            ),

            (
                "INVALID_REORDER_LEVEL",
                F.col("reorder_level").isNotNull() &
                (F.col("reorder_level") < 0)
            )

        ])

    # --------------------------------------------------------
    # 5. WAREHOUSE VALIDATION
    # --------------------------------------------------------

    elif dataset_name == "warehouses":

        rules.append((
            "INVALID_WAREHOUSE_CAPACITY",
            F.col("capacity").isNotNull() &
            (F.col("capacity") <= 0)
        ))

    # --------------------------------------------------------
    # 6. PURCHASE ORDER VALIDATION
    # --------------------------------------------------------

    elif dataset_name == "purchase_orders":

        rules.extend([

            (
                "INVALID_PURCHASE_QUANTITY",
                F.col("quantity").isNotNull() &
                (F.col("quantity") <= 0)
            ),

            (
                "INVALID_PURCHASE_PRICE",
                F.col("unit_price").isNotNull() &
                (F.col("unit_price") <= 0)
            ),

            (
                "INVALID_ORDER_DATE",
                F.col("order_date").isNotNull() &
                (F.trim(F.col("order_date")) != "") &
                F.try_to_timestamp(
                    F.col("order_date"),
                    F.lit("yyyy-MM-dd")
                ).isNull()
            ),

            (
                "INVALID_EXPECTED_DATE",
                F.col("expected_date").isNotNull() &
                (F.trim(F.col("expected_date")) != "") &
                F.try_to_timestamp(
                    F.col("expected_date"),
                    F.lit("yyyy-MM-dd")
                ).isNull()
            ),

            (
                "EXPECTED_DATE_BEFORE_ORDER_DATE",
                F.col("order_date").isNotNull() &
                F.col("expected_date").isNotNull() &
                (F.trim(F.col("order_date")) != "") &
                (F.trim(F.col("expected_date")) != "") &
                (
                    F.try_to_timestamp(
                        F.col("expected_date"),
                        F.lit("yyyy-MM-dd")
                    ) <
                    F.try_to_timestamp(
                        F.col("order_date"),
                        F.lit("yyyy-MM-dd")
                    )
                )
            )

        ])

    # --------------------------------------------------------
    # 7. INVENTORY VALIDATION
    # --------------------------------------------------------

    elif dataset_name == "inventory":

        rules.extend([

            (
                "NEGATIVE_AVAILABLE_QUANTITY",
                F.col("available_quantity").isNotNull() &
                (F.col("available_quantity") < 0)
            ),

            (
                "NEGATIVE_RESERVED_QUANTITY",
                F.col("reserved_quantity").isNotNull() &
                (F.col("reserved_quantity") < 0)
            ),

            (
                "NEGATIVE_STOCK_ON_HAND",
                F.col("stock_on_hand").isNotNull() &
                (F.col("stock_on_hand") < 0)
            ),

            (
                "INVENTORY_QUANTITY_MISMATCH",
                F.col("available_quantity").isNotNull() &
                F.col("reserved_quantity").isNotNull() &
                F.col("stock_on_hand").isNotNull() &
                (
                    F.col("stock_on_hand") !=
                    (
                        F.col("available_quantity") +
                        F.col("reserved_quantity")
                    )
                )
            )

        ])

    # --------------------------------------------------------
    # 8. SHIPMENT VALIDATION
    # --------------------------------------------------------

    elif dataset_name == "shipments":

        # Normalize blank dates to NULL for validation.
        dispatch_date = F.when(
            F.trim(F.col("dispatch_date")) == "",
            F.lit(None).cast("string")
        ).otherwise(F.trim(F.col("dispatch_date")))

        delivery_date = F.when(
            F.trim(F.col("delivery_date")) == "",
            F.lit(None).cast("string")
        ).otherwise(F.trim(F.col("delivery_date")))

        parsed_dispatch_date = F.try_to_timestamp(
            dispatch_date
        )

        parsed_delivery_date = F.try_to_timestamp(
            delivery_date
        )

        rules.extend([

            # Dispatch date is required and must be valid.
            (
                "INVALID_DISPATCH_DATE",
                dispatch_date.isNotNull() &
                parsed_dispatch_date.isNull()
            ),

            # Delivery date is optional.
            # Blank delivery dates are valid for shipments
            # that have not yet been delivered.
            # A nonblank delivery date must be valid.
            (
                "INVALID_DELIVERY_DATE",
                delivery_date.isNotNull() &
                parsed_delivery_date.isNull()
            ),

            # Compare dates only when both dates are present
            # and successfully parsed.
            (
                "DELIVERY_DATE_BEFORE_DISPATCH_DATE",
                dispatch_date.isNotNull() &
                delivery_date.isNotNull() &
                parsed_dispatch_date.isNotNull() &
                parsed_delivery_date.isNotNull() &
                (
                    parsed_delivery_date <
                    parsed_dispatch_date
                )
            )

        ])

    # --------------------------------------------------------
    # 9. SHIPMENT EVENT VALIDATION
    # --------------------------------------------------------

    elif dataset_name == "shipment_events":

        event_timestamp = F.when(
            F.trim(F.col("event_timestamp")) == "",
            F.lit(None).cast("string")
        ).otherwise(F.trim(F.col("event_timestamp")))

        rules.append((
            "INVALID_EVENT_TIMESTAMP",
            event_timestamp.isNotNull() &
            F.try_to_timestamp(
                event_timestamp
            ).isNull()
        ))

    # --------------------------------------------------------
    # 10. COMBINE ALL VALIDATION CONDITIONS
    # --------------------------------------------------------

    invalid_condition = F.lit(False)

    reason_columns = []

    for reason, condition in rules:

        safe_condition = F.coalesce(
            condition,
            F.lit(False)
        )

        invalid_condition = (
            invalid_condition | safe_condition
        )

        reason_columns.append(
            F.when(
                safe_condition,
                F.lit(reason)
            )
        )

    # --------------------------------------------------------
    # 11. SEPARATE VALID AND INVALID RECORDS
    # --------------------------------------------------------

    valid_df = df.filter(
        ~invalid_condition
    )

    quarantine_df = (
        df.filter(invalid_condition)
        .withColumn(
            "quarantine_reason",
            F.concat_ws("|", *reason_columns)
        )
    )

    return valid_df, quarantine_df
