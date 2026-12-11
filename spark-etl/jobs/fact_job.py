from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)
import argparse


def slickdeal_basic_transform(df):
    df = df.withColumn(
        "deal_price",
        F.when(df["deal_price"] == "Free", 0.0)
        .otherwise(F.regexp_replace(df["deal_price"], "^(.*?)\$", ""))
        .cast(DoubleType()),
    )
    df = df.withColumn(
        "original_price",
        F.when(df["original_price"] == "Free", 0.0)
        .otherwise(F.regexp_replace(df["original_price"], "^(.*?)\$", ""))
        .cast(DoubleType()),
    )
    df = df.withColumn(
        "views",
        F.regexp_replace(F.regexp_replace(F.col("views"), " Views", ""), ",", "").cast(
            IntegerType()
        ),
    )

    return df


def get_deal_finder_key(df, dim_deal_finder):
    df = (
        df.alias("fact")
        .join(dim_deal_finder.alias("dim"), "deal_finder", how="left")
        .select("fact.*", "dim.deal_finder_key")
        .drop("deal_finder")
    )

    return df


def get_store_key(df, dim_store):
    df = (
        df.alias("fact")
        .join(dim_store.alias("dim"), "store", how="left")
        .filter("date BETWEEN start_date AND end_date")
        .select("fact.*", "dim.store_key")
        .drop("store")
    )

    return df


# def write_fact_file(df, fact_name):
#     df.write.mode("overwrite").json(
#         f"s3://airflow-20240924/tmp/{fact_name}"
#     )
#     df = spark.read.json(f"s3://airflow-20240924/tmp/{fact_name}", multiLine=True)
#     df.write.mode("overwrite").json(
#         f"s3://airflow-20240924/data_warehouse/{fact_name}"
#     )


def main(spark):
    current_slickdeal_s3_path = (
        "s3://airflow-20240924/slickdeals_data/deals_02_14_10AM.json"
    )
    date = '2026-02-14'
    hour = 9


    previous_slickdeal_s3_path = "s3://airflow-20240924/slickdeals_data/deals_02_14_9AM.json"
    deal_finder_s3_path = f"s3://airflow-20240924/data_warehouse/dim_deal_finder/date={date}/hour={hour+1}"
    store_s3_path = f"s3://airflow-20240924/data_warehouse/dim_store/date={date}/hour={hour+1}"

    dim_deal_finder = spark.read.parquet(deal_finder_s3_path)
    dim_store = spark.read.parquet(store_s3_path)

    dim_deal_finder.show(100, truncate=False)
    dim_store.show()

    df_new = spark.read.json(current_slickdeal_s3_path, multiLine=True)
    df_new = slickdeal_basic_transform(df_new)

    ### Check if previous S3 path data exists
    try:
        df_old = spark.read.json(previous_slickdeal_s3_path, multiLine=True)
        df_old = slickdeal_basic_transform(df_old)
    except:
        schema = StructType(
            [
                StructField("store", StringType(), True),
                StructField("store_address", StringType(), True),
                StructField("title", StringType(), True),
                StructField("title_link", StringType(), True),
                StructField("deal_price", StringType(), True),
                StructField("original_price", StringType(), True),
                StructField("deal_finder", StringType(), True),
                StructField("vote_count", StringType(), True),
                StructField("comment_count", StringType(), True),
                StructField("views", StringType(), True),
                StructField("editors_note", StringType(), True),
                StructField("date", StringType(), True),
                StructField("hour", StringType(), True),
            ]
        )
        df_old = spark.createDataFrame([], schema)

    ## Dimension Look up
    df_new = get_deal_finder_key(df_new, dim_deal_finder)
    df_new = get_store_key(df_new, dim_store)

    ## New Entry in Fact Table
    df_slickdeal_new = df_new.alias("df_new").join(
        df_old.alias("df_old"), "title", how="leftanti"
    )
    df_slickdeal_new = (
        df_slickdeal_new.withColumn("deal_key", F.expr("uuid()"))
        .withColumn("is_initial_read", F.lit(True))
        .withColumnRenamed("date", "date_key")
    )
    df_slickdeal_new = df_slickdeal_new.select(
        "title",
        "editors_note",
        "deal_price",
        "original_price",
        "deal_finder_key",
        "store_key",
        F.lit(True).alias("is_initial_read"),
        "comment_count",
        "views",
        "vote_count",
        "date_key",
    )
    print("df_slickdeal_new")
    df_slickdeal_new.show()

    # Update exisiting fact table
    df_slickdeal_updated = df_new.alias("df_new").join(
        df_old.alias("df_old"), "title", how="inner"
    )
    print("found the following needs to update")
    df_slickdeal_updated.show()

    df_slickdeal_updated = df_slickdeal_updated.select(
        "title",
        "df_new.editors_note",
        F.col("df_new.date").alias("date_key"),
        "df_new.deal_price",
        "df_new.original_price",
        "df_new.deal_finder_key",
        "df_new.store_key",
        F.lit(False).alias("is_initial_read"),
        (
            df_slickdeal_updated["df_new.comment_count"]
            - df_slickdeal_updated["df_old.comment_count"]
        ).alias("comment_count"),
        (
            df_slickdeal_updated["df_new.views"] - df_slickdeal_updated["df_old.views"]
        ).alias("views"),
        (
            df_slickdeal_updated["df_new.vote_count"]
            - df_slickdeal_updated["df_old.vote_count"]
        ).alias("vote_count"),
    )
    print("df_slickdeal_updated")
    df_slickdeal_updated.show()

    print("deal_f")
    deal_f = df_slickdeal_updated.unionByName(df_slickdeal_new)
    deal_f.show(25)

    # write_fact_file(deal_f, "deal_f")
    deal_f.write.mode("overwrite").parquet(
        f"s3://airflow-20240924/data_warehouse/deal_f/date={date}/hour={hour+1}"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    # parser.add_argument(
    #     "--current_slickdeal_s3_path",
    #     help="Current Slickdeal S3 location",
    #     required=True,
    # )
    # args = parser.parse_args()

    # Create SparkSession
    spark = SparkSession.builder.appName("slickdeal_spark_fact_job").getOrCreate()

    # Run main function
    main(spark)
