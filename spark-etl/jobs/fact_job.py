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
        .otherwise(F.regexp_replace(df["deal_price"], r"^(.*?)\$", ""))
        .cast(DoubleType()),
    )
    df = df.withColumn(
        "original_price",
        F.when(df["original_price"] == "Free", 0.0)
        .otherwise(F.regexp_replace(df["original_price"], r"^(.*?)\$", ""))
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
#         f"s3://slickdeals-etl-bucket/tmp/{fact_name}"
#     )
#     df = spark.read.json(f"s3://slickdeals-etl-bucket/tmp/{fact_name}", multiLine=True)
#     df.write.mode("overwrite").json(
#         f"s3://slickdeals-etl-bucket/data_warehouse/{fact_name}"
#     )


def assert_null_rate(df, column, max_rate, label):
    total = df.count()
    if total == 0:
        return
    nulls = df.filter(F.col(column).isNull() | (F.col(column).cast("string") == "")).count()
    rate = nulls / float(total)
    if rate > max_rate:
        raise ValueError(f"{label} null rate for {column} is {rate} max {max_rate}")


def s3_uri(bucket, key):
    return f"s3://{bucket}/{key}"


def main(spark, bucket, run_date, run_hour, prev_date, prev_hour, raw_prefix, warehouse_prefix):
    spark.sparkContext._jsc.hadoopConfiguration().set(
        "mapreduce.fileoutputcommitter.marksuccessfuljobs", "false"
    )
    current_slickdeal_s3_path = s3_uri(
        bucket, f"{raw_prefix}/date={run_date}/hour={int(run_hour)}/deals.json"
    )
    previous_slickdeal_s3_path = s3_uri(
        bucket, f"{raw_prefix}/date={prev_date}/hour={int(prev_hour)}/deals.json"
    )
    deal_finder_s3_path = s3_uri(
        bucket,
        f"{warehouse_prefix}/dim_deal_finder/date={run_date}/hour={int(run_hour)}",
    )
    store_s3_path = s3_uri(
        bucket, f"{warehouse_prefix}/dim_store/date={run_date}/hour={int(run_hour)}"
    )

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
    assert_null_rate(deal_f, "title", 0.0, "deal_f")
    assert_null_rate(deal_f, "deal_price", 0.5, "deal_f")

    # write_fact_file(deal_f, "deal_f")
    deal_f.write.mode("overwrite").parquet(
        s3_uri(
            bucket, f"{warehouse_prefix}/deal_f/date={run_date}/hour={int(run_hour)}"
        )
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--run-date", required=True)
    parser.add_argument("--run-hour", required=True)
    parser.add_argument("--prev-date", required=True)
    parser.add_argument("--prev-hour", required=True)
    parser.add_argument("--raw-prefix", default="raw")
    parser.add_argument("--warehouse-prefix", default="data_warehouse")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("slickdeal_spark_fact_job").getOrCreate()
    main(
        spark,
        args.bucket,
        args.run_date,
        args.run_hour,
        args.prev_date,
        args.prev_hour,
        args.raw_prefix,
        args.warehouse_prefix,
    )
