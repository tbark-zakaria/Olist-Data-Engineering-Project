
# ==================================================
# Olist Data Engineering Project
# ETL Pipeline: RAW to CLEAN
# AWS Glue 5.0 - PySpark
# ==================================================

import sys
import os
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F


# 1. Initialize AWS Glue

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

spark.conf.set("spark.sql.shuffle.partitions", "8")
spark.conf.set("spark.sql.ansi.enabled", "false")


# 2. Define S3 paths

BUCKET = os.environ["OLIST_S3_BUCKET"]

RAW_PATH = f"s3://{BUCKET}/raw/"
CLEAN_PATH = f"s3://{BUCKET}/clean/"


# 3. Define CSV datasets

datasets = [
    "customers",
    "orders",
    "order_items",
    "payments",
    "reviews",
    "products",
    "sellers",
    "geolocation",
    "category_translation"
]


# 4. Read CSV files

def read_csv(name):

    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "true")
        .option("quote", '"')
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(RAW_PATH + name + "/")
    )


# 5. General data cleaning

def general_cleaning(df):

    for column in df.columns:

        df = df.withColumn(
            column,
            F.trim(F.col(column))
        )

        df = df.withColumn(
            column,
            F.when(
                F.col(column) == "",
                F.lit(None)
            ).otherwise(F.col(column))
        )

    return df.dropDuplicates()


# 6. Convert data types

def cast_columns(df, columns, data_type):

    for column in columns:

        if column in df.columns:

            df = df.withColumn(
                column,
                F.col(column).cast(data_type)
            )

    return df


# 7. Dataset-specific transformations

def transform_data(df, name):

    if name == "customers":

        df = df.withColumn(
            "customer_city",
            F.lower(F.col("customer_city"))
        )

        df = df.withColumn(
            "customer_state",
            F.upper(F.col("customer_state"))
        )

        df = df.withColumn(
            "customer_zip_code_prefix",
            F.lpad("customer_zip_code_prefix", 5, "0")
        )


    elif name == "orders":

        date_columns = [
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        ]

        for column in date_columns:

            df = df.withColumn(
                column,
                F.to_timestamp(
                    F.col(column),
                    "yyyy-MM-dd HH:mm:ss"
                )
            )

        df = df.withColumn(
            "order_status",
            F.lower(F.col("order_status"))
        )


    elif name == "order_items":

        df = cast_columns(
            df,
            ["order_item_id"],
            "int"
        )

        df = cast_columns(
            df,
            ["price", "freight_value"],
            "decimal(12,2)"
        )

        df = df.withColumn(
            "shipping_limit_date",
            F.to_timestamp("shipping_limit_date")
        )


    elif name == "payments":

        df = cast_columns(
            df,
            [
                "payment_sequential",
                "payment_installments"
            ],
            "int"
        )

        df = cast_columns(
            df,
            ["payment_value"],
            "decimal(12,2)"
        )


    elif name == "reviews":

        df = cast_columns(
            df,
            ["review_score"],
            "int"
        )

        for column in [
            "review_creation_date",
            "review_answer_timestamp"
        ]:

            df = df.withColumn(
                column,
                F.to_timestamp(F.col(column))
            )


    elif name == "products":

        df = df.withColumnRenamed(
            "product_name_lenght",
            "product_name_length"
        )

        df = df.withColumnRenamed(
            "product_description_lenght",
            "product_description_length"
        )

        df = cast_columns(
            df,
            [
                "product_name_length",
                "product_description_length",
                "product_photos_qty",
                "product_weight_g",
                "product_length_cm",
                "product_height_cm",
                "product_width_cm"
            ],
            "int"
        )

        df = df.fillna({
            "product_category_name": "unknown"
        })


    elif name == "sellers":

        df = df.withColumn(
            "seller_city",
            F.lower(F.col("seller_city"))
        )

        df = df.withColumn(
            "seller_state",
            F.upper(F.col("seller_state"))
        )

        df = df.withColumn(
            "seller_zip_code_prefix",
            F.lpad("seller_zip_code_prefix", 5, "0")
        )


    elif name == "geolocation":

        df = cast_columns(
            df,
            ["geolocation_lat", "geolocation_lng"],
            "double"
        )

        df = df.withColumn(
            "geolocation_zip_code_prefix",
            F.lpad("geolocation_zip_code_prefix", 5, "0")
        )

        df = df.withColumn(
            "geolocation_city",
            F.lower(F.col("geolocation_city"))
        )

        df = df.withColumn(
            "geolocation_state",
            F.upper(F.col("geolocation_state"))
        )


    return df


# 8. Data quality validation

def validate_data(df, name):

    total = df.count()

    if total == 0:

        raise ValueError(
            f"Dataset {name} is empty."
        )

    null_counts = df.select([
        F.count(
            F.when(F.col(c).isNull(), 1)
        ).alias(c)
        for c in df.columns
    ])

    print(f"Data quality report: {name}")
    print(f"Total rows: {total}")

    null_counts.show(truncate=False)

    return total


# 9. Write clean Parquet files

def write_parquet(df, name):

    (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(CLEAN_PATH + name + "/")
    )

    print(f"Successfully saved: {name}")


# 10. Execute CSV ETL pipeline

for name in datasets:

    print(f"Processing dataset: {name}")

    raw_df = read_csv(name)

    original_count = raw_df.count()

    clean_df = general_cleaning(raw_df)

    clean_df = transform_data(clean_df, name)

    clean_df = clean_df.dropDuplicates().cache()

    clean_count = validate_data(clean_df, name)

    print(f"Original rows: {original_count}")
    print(f"Clean rows: {clean_count}")
    print(f"Rows removed: {original_count - clean_count}")

    write_parquet(clean_df, name)

    clean_df.unpersist()


# 11. Process Brazilian states JSON

states_df = (
    spark.read
    .option("multiLine", "true")
    .json(RAW_PATH + "states/")
)

states_df = states_df.select(
    F.upper(F.trim("sigla")).alias("state_code"),
    F.trim("nome").alias("state_name"),
    F.upper(F.trim("regiao")).alias("region_code")
)

states_df = states_df.dropDuplicates().cache()

states_count = validate_data(states_df, "states")

if states_count != 27:

    raise ValueError(
        "Expected 27 Brazilian federative units."
    )

if states_df.select("state_code").distinct().count() != 27:

    raise ValueError("Duplicate state codes detected.")

if states_df.filter(
    F.col("state_code").isNull()
    | F.col("state_name").isNull()
    | F.col("region_code").isNull()
).count() > 0:

    raise ValueError("Missing values in states dataset.")

write_parquet(states_df, "states")

states_df.unpersist()


# 12. Finish ETL job

print("======================================")
print("RAW TO CLEAN ETL COMPLETED SUCCESSFULLY")
print("All 10 datasets processed.")
print("======================================")

job.commit()
