
import sys
import os
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ==================================================
# 1. INITIALIZE AWS GLUE JOB
# ==================================================

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

spark.conf.set("spark.sql.shuffle.partitions", "16")
spark.conf.set("spark.sql.session.timeZone", "UTC")

# ==================================================
# 2. DEFINE S3 PATHS
# ==================================================

BUCKET = os.environ["OLIST_S3_BUCKET"]


CLEAN_PATH = f"s3://{BUCKET}/clean/"
CURATED_PATH = f"s3://{BUCKET}/curated/"



def read_clean(table_name):
    return spark.read.parquet(
        CLEAN_PATH + table_name + "/"
    )


def write_curated(df, table_name):
    df.coalesce(2).write \
        .mode("overwrite") \
        .option("compression", "snappy") \
        .parquet(CURATED_PATH + table_name + "/")

    print(f"Successfully written: {table_name}")


# ==================================================
# 3. READ CLEAN DATASETS
# ==================================================

customers = read_clean("customers")
orders = read_clean("orders")
order_items = read_clean("order_items")
payments = read_clean("payments")
products = read_clean("products")
sellers = read_clean("sellers")
reviews = read_clean("reviews")
geolocation = read_clean("geolocation")
category_translation = read_clean("category_translation")
states = read_clean("states")

# ==================================================
# 4. HELPER FUNCTIONS
# ==================================================


def normalize_zip(column_name):
    value = F.trim(F.col(column_name).cast("string"))

    return F.when(
        value.rlike("^[0-9]{1,5}$"),
        F.lpad(value, 5, "0")
    )


def normalize_state(column_name):
    return F.upper(F.trim(F.col(column_name)))


def location_key(zip_column, state_column):
    return F.when(
        F.col(zip_column).isNotNull() &
        F.col(state_column).isNotNull(),
        F.concat_ws(
            "_",
            F.col(state_column),
            F.col(zip_column)
        )
    )


def date_key(column_name):
    return F.date_format(
        F.col(column_name),
        "yyyyMMdd"
    ).cast("int")


# ==================================================
# 5. DIMENSION: CUSTOMERS
# ==================================================

dim_customers = customers \
    .withColumn(
        "customer_zip_code_prefix",
        normalize_zip("customer_zip_code_prefix")
    ) \
    .withColumn(
        "customer_state",
        normalize_state("customer_state")
    ) \
    .withColumn(
        "customer_location_key",
        location_key(
            "customer_zip_code_prefix",
            "customer_state"
        )
    )

# ==================================================
# 6. DIMENSION: SELLERS
# ==================================================

dim_sellers = sellers \
    .withColumn(
        "seller_zip_code_prefix",
        normalize_zip("seller_zip_code_prefix")
    ) \
    .withColumn(
        "seller_state",
        normalize_state("seller_state")
    ) \
    .withColumn(
        "seller_location_key",
        location_key(
            "seller_zip_code_prefix",
            "seller_state"
        )
    )

# ==================================================
# 7. DIMENSION: CATEGORY
# ==================================================

products = products.withColumn(
    "product_category_name",
    F.coalesce(
        F.col("product_category_name"),
        F.lit("unknown")
    )
)

category_names = products \
    .select("product_category_name") \
    .unionByName(
        category_translation.select(
            "product_category_name"
        )
    ) \
    .filter(F.col("product_category_name").isNotNull()) \
    .distinct()

dim_category = category_names.join(
    category_translation,
    "product_category_name",
    "left"
).withColumn(
    "product_category_name_english",
    F.coalesce(
        F.col("product_category_name_english"),
        F.lit("unknown")
    )
).withColumn(
    "category_key",
    F.sha2(F.col("product_category_name"), 256)
)

# ==================================================
# 8. DIMENSION: PRODUCTS
# ==================================================

dim_products = products.join(
    dim_category.select(
        "product_category_name",
        "product_category_name_english",
        "category_key"
    ),
    "product_category_name",
    "left"
)

# ==================================================
# 9. DIMENSION: LOCATION
# ==================================================

geo = geolocation \
    .withColumn(
        "zip_code_prefix",
        normalize_zip("geolocation_zip_code_prefix")
    ) \
    .withColumn(
        "state_code",
        normalize_state("geolocation_state")
    )

# Aggregate coordinates to avoid duplicated joins

geo_aggregated = geo \
    .filter(
        F.col("zip_code_prefix").isNotNull() &
        F.col("state_code").isNotNull()
    ) \
    .groupBy("zip_code_prefix", "state_code") \
    .agg(
        F.avg("geolocation_lat").alias("latitude"),
        F.avg("geolocation_lng").alias("longitude"),
        F.count("*").alias("geolocation_point_count")
    )

customer_locations = dim_customers.select(
    F.col("customer_zip_code_prefix").alias(
        "zip_code_prefix"
    ),
    F.col("customer_state").alias("state_code")
)

seller_locations = dim_sellers.select(
    F.col("seller_zip_code_prefix").alias(
        "zip_code_prefix"
    ),
    F.col("seller_state").alias("state_code")
)

all_locations = customer_locations \
    .unionByName(seller_locations) \
    .unionByName(
        geo_aggregated.select(
            "zip_code_prefix",
            "state_code"
        )
    ) \
    .filter(
        F.col("zip_code_prefix").isNotNull() &
        F.col("state_code").isNotNull()
    ) \
    .distinct()

dim_location = all_locations \
    .join(
        geo_aggregated,
        ["zip_code_prefix", "state_code"],
        "left"
    ) \
    .join(
        states,
        "state_code",
        "left"
    ) \
    .withColumn(
        "location_key",
        location_key(
            "zip_code_prefix",
            "state_code"
        )
    )

# ==================================================
# 10. DIMENSION: DATE
# ==================================================

date_bounds = orders.select(
    F.min(
        F.to_date("order_purchase_timestamp")
    ).alias("start_date"),
    F.max(
        F.to_date("order_purchase_timestamp")
    ).alias("end_date")
)

dim_date = date_bounds.select(
    F.explode(
        F.sequence(
            F.col("start_date"),
            F.col("end_date"),
            F.expr("INTERVAL 1 DAY")
        )
    ).alias("full_date")
).withColumn(
    "date_key",
    date_key("full_date")
).withColumn(
    "year",
    F.year("full_date")
).withColumn(
    "quarter",
    F.quarter("full_date")
).withColumn(
    "month",
    F.month("full_date")
).withColumn(
    "month_name",
    F.date_format("full_date", "MMMM")
).withColumn(
    "day",
    F.dayofmonth("full_date")
).withColumn(
    "day_name",
    F.date_format("full_date", "EEEE")
).withColumn(
    "day_of_week",
    F.dayofweek("full_date")
).withColumn(
    "is_weekend",
    F.dayofweek("full_date").isin(1, 7)
)

# ==================================================
# 11. AGGREGATE REVIEWS BY ORDER
# ==================================================

reviews_aggregated = reviews.groupBy(
    "order_id"
).agg(
    F.avg("review_score").alias("avg_review_score"),
    F.count("review_score").alias("review_count"),
    F.sum("review_score").alias("review_score_sum")
)

# ==================================================
# 12. PREPARE ORDERS
# ==================================================

orders_enriched = orders \
    .withColumn(
        "date_key",
        date_key("order_purchase_timestamp")
    ) \
    .withColumn(
        "delivery_days",
        F.when(
            (F.col("order_status") == "delivered") &
            F.col("order_delivered_customer_date")
             .isNotNull(),
            F.datediff(
                F.col("order_delivered_customer_date"),
                F.col("order_purchase_timestamp")
            )
        )
    ) \
    .withColumn(
        "delivery_delay_days",
        F.when(
            (F.col("order_status") == "delivered") &
            F.col("order_delivered_customer_date")
             .isNotNull(),
            F.datediff(
                F.col("order_delivered_customer_date"),
                F.col("order_estimated_delivery_date")
            )
        )
    ) \
    .withColumn(
        "delivery_date_missing_flag",
        F.when(
            (F.col("order_status") == "delivered") &
            F.col("order_delivered_customer_date")
             .isNull(),
            1
        ).otherwise(0)
    ) \
    .join(
        dim_customers.select(
            "customer_id",
            "customer_location_key"
        ),
        "customer_id",
        "left"
    )

# ==================================================
# 13. FACT TABLE: SALES
# Grain: One row per order item
# ==================================================

fact_sales = order_items \
    .join(
        orders_enriched,
        "order_id",
        "left"
    ) \
    .join(
        dim_products.select(
            "product_id",
            "category_key"
        ),
        "product_id",
        "left"
    ) \
    .join(
        dim_sellers.select(
            "seller_id",
            "seller_location_key"
        ),
        "seller_id",
        "left"
    ) \
    .join(
        reviews_aggregated,
        "order_id",
        "left"
    ) \
    .withColumn(
        "quantity",
        F.lit(1)
    ) \
    .withColumn(
        "total_item_value",
        (
            F.col("price") +
            F.col("freight_value")
        ).cast("decimal(14,2)")
    )

# Mark the first item in each order
# to prevent counting order-level metrics repeatedly

order_window = Window.partitionBy(
    "order_id"
).orderBy("order_item_id")

fact_sales = fact_sales \
    .withColumn(
        "is_first_order_item",
        F.row_number().over(order_window) == 1
    ) \
    .withColumn(
        "order_count",
        F.when(
            F.col("is_first_order_item"), 1
        ).otherwise(0)
    ) \
    .withColumn(
        "review_count",
        F.when(
            F.col("is_first_order_item"),
            F.coalesce(
                F.col("review_count"),
                F.lit(0)
            )
        ).otherwise(0)
    ) \
    .withColumn(
        "review_score_sum",
        F.when(
            F.col("is_first_order_item"),
            F.coalesce(
                F.col("review_score_sum"),
                F.lit(0)
            )
        ).otherwise(0)
    )

# ==================================================
# 14. FACT TABLE: PAYMENTS
# Grain: One row per payment transaction
# ==================================================

fact_payments = payments.join(
    orders_enriched.select(
        "order_id",
        "customer_id",
        "customer_location_key",
        "date_key",
        "order_status"
    ),
    "order_id",
    "left"
)

# ==================================================
# 15. VALIDATE FACT TABLE ROW COUNTS
# ==================================================

source_sales_count = order_items.count()
fact_sales_count = fact_sales.count()

source_payments_count = payments.count()
fact_payments_count = fact_payments.count()

if source_sales_count != fact_sales_count:
    raise ValueError(
        "Sales fact row count mismatch"
    )

if source_payments_count != fact_payments_count:
    raise ValueError(
        "Payments fact row count mismatch"
    )

print(f"Sales rows: {fact_sales_count}")
print(f"Payment rows: {fact_payments_count}")

# ==================================================
# 16. WRITE CURATED DATASETS
# ==================================================

curated_tables = {
    "dim_customers": dim_customers,
    "dim_products": dim_products,
    "dim_sellers": dim_sellers,
    "dim_category": dim_category,
    "dim_location": dim_location,
    "dim_date": dim_date,
    "fact_sales": fact_sales,
    "fact_payments": fact_payments
}

for table_name, dataframe in curated_tables.items():
    write_curated(dataframe, table_name)

# ==================================================
# 17. COMPLETE GLUE JOB
# ==================================================

print("CURATED DATA MODEL CREATED SUCCESSFULLY")

job.commit()
