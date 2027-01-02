# Databricks notebook source
# Databricks notebook source

# COMMAND ----------
# MAGIC %md
# MAGIC # 10 — Gold Build
# MAGIC
# MAGIC **Purpose**
# MAGIC
# MAGIC Builds business-facing Gold dimensions and facts from trusted Silver data.
# MAGIC
# MAGIC **Gold outputs**
# MAGIC - `dim_address`
# MAGIC - `dim_product`
# MAGIC - `fact_orders`
# MAGIC - `fact_order_items`
# MAGIC - `fact_payments`
# MAGIC - `fact_subscriptions`
# MAGIC - `fact_support_tickets`
# MAGIC - `agg_customer_360` (view, one row for each current customer)
# MAGIC
# MAGIC `dim_customer` is maintained separately by `09_customer_scd2`.
# MAGIC
# MAGIC **Important**
# MAGIC
# MAGIC Gold must not expose technical pipeline metadata.
# MAGIC
# MAGIC If a required Silver table has no rows, the notebook fails.
# MAGIC If all required Silver tables are healthy, Gold is rebuilt idempotently.

from pyspark.sql import functions as F

CATALOG = "customer360_dev"

TECHNICAL_COLUMNS = {
    "_source_file",
    "_source_system",
    "_load_type",
    "_ingestion_timestamp",
    "_pipeline_run_id",
    "_quarantined_at",
    "_quarantine_reason",
    "_cdc_entity",
    "_cdc_classified_at"
}


# COMMAND ----------

GOLD_MAPPING = {

    "addresses": {
        "target": "dim_address",
        "key": "address_id"
    },

    "products": {
        "target": "dim_product",
        "key": "product_id"
    },

    "orders": {
        "target": "fact_orders",
        "key": "order_id"
    },

    "order_items": {
        "target": "fact_order_items",
        "key": "order_item_id"
    },

    "payments": {
        "target": "fact_payments",
        "key": "payment_id"
    },

    "subscriptions": {
        "target": "fact_subscriptions",
        "key": "subscription_id"
    },

    "support_tickets": {
        "target": "fact_support_tickets",
        "key": "ticket_id"
    }
}

# COMMAND ----------

validation_failures = []

for source_entity, config in GOLD_MAPPING.items():

    silver_table = (
        f"{CATALOG}."
        f"silver."
        f"{source_entity}"
    )

    if not spark.catalog.tableExists(
        silver_table
    ):

        validation_failures.append(
            f"{silver_table} missing"
        )

        continue

    silver_df = (
        spark.table(
            silver_table
        )
    )

    if (
        silver_df
        .limit(1)
        .count()
        == 0
    ):

        validation_failures.append(
            f"{silver_table} contains zero rows"
        )

    key = config["key"]

    if key not in silver_df.columns:

        validation_failures.append(
            f"{silver_table}: "
            f"business key {key} missing"
        )


# COMMAND ----------

if validation_failures:

    print(
        "Gold build blocked."
    )

    for failure in validation_failures:

        print(
            f" - {failure}"
        )

    raise ValueError(
        "Gold prerequisite validation failed: "
        + " | ".join(
            validation_failures
        )
    )

# COMMAND ----------

def business_columns(df):

    return [

        column_name

        for column_name
        in df.columns

        if (
            column_name
            not in TECHNICAL_COLUMNS

            and

            not column_name.startswith("_")
        )
    ]

# COMMAND ----------

# DBTITLE 1,Gold build loop
gold_results = []

for source_entity, config in GOLD_MAPPING.items():

    source_table = (
        f"{CATALOG}."
        f"silver."
        f"{source_entity}"
    )

    target_table = (
        f"{CATALOG}."
        f"gold."
        f"{config['target']}"
    )

    key = (
        config["key"]
    )

    print(
        f"\nBuilding {target_table}"
    )

    source_df = (
        spark.table(
            source_table
        )
    )

    selected_columns = (
        business_columns(
            source_df
        )
    )

    gold_df = (

        source_df

        .select(
            *selected_columns
        )
    )

    duplicate_count = (

        gold_df

        .groupBy(
            key
        )

        .count()

        .filter(
            F.col(
                "count"
            )
            > 1
        )

        .count()
    )

    if duplicate_count > 0:

        raise ValueError(
            f"{source_entity}: "
            f"{duplicate_count} duplicate "
            f"business keys before Gold write."
        )

    row_count = (
        gold_df.count()
    )

    (
        gold_df

        .write

        .format(
            "delta"
        )

        .mode(
            "overwrite"
        )

        .option(
            "overwriteSchema",
            "true"
        )

        .saveAsTable(
            target_table
        )
    )

    gold_results.append(
        (
            source_entity,
            target_table,
            row_count,
            duplicate_count,
            "PASS"
        )
    )

    print(
        f"Completed: "
        f"{target_table} "
        f"rows={row_count:,}"
    )

# COMMAND ----------

DIM_CUSTOMER = (
    f"{CATALOG}.gold.dim_customer"
)

if not spark.catalog.tableExists(
    DIM_CUSTOMER
):

    raise ValueError(
        "Gold dim_customer is missing. "
        "Run 09_customer_scd2 first."
    )

# COMMAND ----------

dim_customer_df = (
    spark.table(
        DIM_CUSTOMER
    )
)

current_customer_count = (

    dim_customer_df

    .filter(
        F.col(
            "is_current"
        )
        == True
    )

    .count()
)

if current_customer_count == 0:

    raise ValueError(
        "dim_customer contains no "
        "current customer versions."
    )

# COMMAND ----------

# DBTITLE 1,Customer 360 view
# One row for each current customer, with their orders, spend,
# subscriptions, support tickets and address.

CUSTOMER_360 = f"{CATALOG}.gold.agg_customer_360"


def first_column(table, names):
    """Return the first of these names that exists as a column in the Gold table."""

    columns = spark.table(f"{CATALOG}.gold.{table}").columns

    for name in names:
        if name in columns:
            return name

    raise ValueError(f"{table} needs one of these columns: {names}")


# Source files do not all use the same names for these three columns.
order_amount = first_column("fact_orders", ["order_amount", "total_amount"])
order_currency = first_column("fact_orders", ["currency_code", "currency"])
subscription_status = first_column("fact_subscriptions", ["subscription_status", "status"])

spark.sql(f"""
CREATE OR REPLACE VIEW {CUSTOMER_360} (
    customer_id COMMENT 'Customer business key, one row for each current customer',
    total_orders_count COMMENT 'All orders, in any status',
    lifetime_spend_amount COMMENT 'Order value without cancelled and returned orders. Empty if the customer paid in several currencies',
    spend_currency COMMENT 'Currency of the spend, or MULTIPLE',
    last_order_timestamp COMMENT 'Time of the latest order',
    active_subscriptions_count COMMENT 'Subscriptions with the status ACTIVE',
    open_support_tickets_count COMMENT 'Tickets with the status OPEN or IN_PROGRESS',
    primary_shipping_city COMMENT 'From the shipping address, or from the primary address if there is none',
    primary_shipping_state COMMENT 'From the same address as the city',
    primary_shipping_country COMMENT 'From the same address as the city'
)
COMMENT 'Customer 360: one row for each current customer'
AS
WITH orders AS (
    SELECT
        customer_id,
        CAST(order_date AS TIMESTAMP) AS order_time,
        CAST({order_amount} AS DECIMAL(14,2)) AS amount,
        {order_currency} AS currency,
        upper(coalesce(order_status, '')) NOT IN ('CANCELLED', 'RETURNED') AS is_spend
    FROM {CATALOG}.gold.fact_orders
),
order_totals AS (
    SELECT
        customer_id,
        count(*) AS orders,
        max(order_time) AS last_order,
        sum(amount) FILTER (WHERE is_spend) AS spend,
        max(currency) FILTER (WHERE is_spend) AS currency,
        count(DISTINCT currency) FILTER (WHERE is_spend) AS currencies
    FROM orders
    GROUP BY customer_id
),
subscription_totals AS (
    SELECT
        customer_id,
        count_if(upper({subscription_status}) = 'ACTIVE') AS active_subscriptions
    FROM {CATALOG}.gold.fact_subscriptions
    GROUP BY customer_id
),
ticket_totals AS (
    SELECT
        customer_id,
        count_if(upper(ticket_status) IN ('OPEN', 'IN_PROGRESS')) AS open_tickets
    FROM {CATALOG}.gold.fact_support_tickets
    GROUP BY customer_id
),
best_address AS (
    SELECT customer_id, city, state, country
    FROM {CATALOG}.gold.dim_address
    QUALIFY row_number() OVER (
        PARTITION BY customer_id
        ORDER BY
            upper(address_type) = 'SHIPPING' DESC,
            lower(CAST(is_primary AS STRING)) = 'true' DESC,
            updated_at DESC,
            address_id
    ) = 1
)
SELECT
    c.customer_id,
    coalesce(o.orders, 0),
    CASE WHEN o.currencies > 1 THEN NULL ELSE coalesce(o.spend, 0) END,
    CASE WHEN o.currencies > 1 THEN 'MULTIPLE' ELSE o.currency END,
    o.last_order,
    coalesce(s.active_subscriptions, 0),
    coalesce(t.open_tickets, 0),
    a.city,
    a.state,
    a.country
FROM {CATALOG}.gold.dim_customer c
LEFT JOIN order_totals o ON o.customer_id = c.customer_id
LEFT JOIN subscription_totals s ON s.customer_id = c.customer_id
LEFT JOIN ticket_totals t ON t.customer_id = c.customer_id
LEFT JOIN best_address a ON a.customer_id = c.customer_id
WHERE c.is_current
""")

# COMMAND ----------

# DBTITLE 1,Check the Customer 360 view
# The totals of the view must match the tables it is made from.

view_check = spark.sql(f"""
SELECT
    (SELECT count(*) FROM {CUSTOMER_360}) AS view_customers,
    (SELECT count(*) FROM {DIM_CUSTOMER} WHERE is_current) AS table_customers,

    (SELECT sum(total_orders_count) FROM {CUSTOMER_360}) AS view_orders,
    (SELECT count(*) FROM {CATALOG}.gold.fact_orders) AS table_orders,

    (SELECT sum(active_subscriptions_count) FROM {CUSTOMER_360}) AS view_subscriptions,
    (SELECT count_if(upper({subscription_status}) = 'ACTIVE')
     FROM {CATALOG}.gold.fact_subscriptions) AS table_subscriptions,

    (SELECT sum(open_support_tickets_count) FROM {CUSTOMER_360}) AS view_tickets,
    (SELECT count_if(upper(ticket_status) IN ('OPEN', 'IN_PROGRESS'))
     FROM {CATALOG}.gold.fact_support_tickets) AS table_tickets,

    (SELECT count(*) FROM {CATALOG}.gold.fact_orders
     WHERE try_cast({order_amount} AS DECIMAL(14,2)) IS NULL) AS unreadable_amounts
""").first()

view_failures = [
    f"{name}: {view_check['view_' + name]} in the view, {view_check['table_' + name]} in Gold"
    for name in ["customers", "orders", "subscriptions", "tickets"]
    if view_check["view_" + name] != view_check["table_" + name]
]

if view_check["unreadable_amounts"] > 0:
    view_failures.append(f"{view_check['unreadable_amounts']} orders without a readable amount")

if view_failures:
    raise ValueError("Customer 360 view check failed: " + " | ".join(view_failures))

print("Customer 360 view check passed.")

# COMMAND ----------

gold_tables = [
    f"{CATALOG}.gold.dim_customer",
    f"{CATALOG}.gold.dim_address",
    f"{CATALOG}.gold.dim_product",
    f"{CATALOG}.gold.fact_orders",
    f"{CATALOG}.gold.fact_order_items",
    f"{CATALOG}.gold.fact_payments",
    f"{CATALOG}.gold.fact_subscriptions",
    f"{CATALOG}.gold.fact_support_tickets",
    CUSTOMER_360
]

metadata_failures = []

for table_name in gold_tables:

    df = (
        spark.table(
            table_name
        )
    )

    bad_columns = [

        column_name

        for column_name
        in df.columns

        if (
            column_name
            in TECHNICAL_COLUMNS

            or

            column_name.startswith(
                "_pipeline"
            )

            or

            column_name.startswith(
                "_source"
            )

            or

            column_name.startswith(
                "_ingestion"
            )

            or

            column_name.startswith(
                "_load"
            )
        )
    ]

    if bad_columns:

        metadata_failures.append(
            f"{table_name}: "
            f"{bad_columns}"
        )

# COMMAND ----------

if metadata_failures:

    raise ValueError(
        "Technical metadata leaked "
        "into Gold: "
        + " | ".join(
            metadata_failures
        )
    )

# COMMAND ----------

result_df = (
    spark.createDataFrame(
        gold_results,
        [
            "source_entity",
            "gold_table",
            "row_count",
            "duplicate_business_keys",
            "status"
        ]
    )
)

display(
    result_df
)

# COMMAND ----------

print(
    "Gold build completed successfully."
)

print(
    f"Current customers: "
    f"{current_customer_count:,}"
)

for table_name in gold_tables:

    count = (
        spark.table(
            table_name
        )
        .count()
    )

    print(
        f"{table_name}: "
        f"{count:,}"
    )