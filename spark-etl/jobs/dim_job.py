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
import boto3


def get_dim_deal_finder(df, dim_deal_finder_df):
    df = df.select("deal_finder").dropDuplicates()
    ## new deal finder
    new_deal_finder = df.join(dim_deal_finder_df, "deal_finder", how="leftanti")
    ## Find the max key dim deal table

    new_deal_finder = new_deal_finder.withColumn("deal_finder_key", F.expr("uuid()"))

    return new_deal_finder.unionByName(dim_deal_finder_df)


def get_dim_store(df, dim_store):
    df = df.select("store", "store_address", "date").distinct()
    

    ### new store
    new_store = (
        df.join(dim_store, "store", "leftanti")
        .withColumn("start_date", F.col("date"))
        .withColumn("end_date", F.lit(99991231))
    )
    new_store = new_store.withColumn("store_key", F.expr("uuid()")).select(
        "store_key", "store", "store_address", "start_date", "end_date"
    )

    print("debug new store")
    new_store.show()

    ### store update
    # print("debug df and dim_store")
    # df.filter(df.store == "Costco Wholesale").show()
    # dim_store.filter(dim_store.store == "Costco Wholesale").show()

    updated_new_store = (
        df.alias("df")
        .join(
            dim_store.select("store", "store_address").alias("dim_store"),
            "store",
            "inner",
        )
        .filter("df.store_address <> dim_store.store_address")
        .withColumn("start_date", F.col("df.date"))
        .withColumn("end_date", F.lit(99991231))
        .withColumn("store_key", F.expr("uuid()"))
    ).select("store_key", "df.store", "df.store_address", "start_date", "end_date")

    print("debug updated_new_store")
    updated_new_store.show()

    updated_old_store = (
        df.select("store", "store_address", "date")
        .alias("df")
        .join(
            dim_store.select("store_key", "store", "store_address", "start_date").alias("dim_store"),
            "store",
            "inner",
        )
        .filter("df.store_address <> dim_store.store_address")
        .withColumn("end_date", F.col("date")-1)
        .withColumn("store_key", F.col("dim_store.store_key"))
    ).select(
        "store_key",
        "store",
        "dim_store.store_address",
        "start_date",
        "end_date",
    )

    print("debug updated_old_store")
    updated_old_store.show()

    updated_store = updated_new_store.unionByName(updated_old_store)
    print("debug updated store")
    updated_store.show()

    ### Store no change
    store_no_change = dim_store.join(updated_store.select("store").distinct(), "store", "leftanti")
    print("debug store_no_change")
    store_no_change.show()
    

    return store_no_change.unionByName(updated_store).unionByName(new_store)


# def write_dim_file(df, dim_name):
#     df.write.mode("overwrite").json(f"s3://slickdeals-etl-bucket/tmp/{dim_name}")
#     tmp_df = spark.read.json(f"s3://slickdeals-etl-bucket/tmp/{dim_name}/*", multiLine=True)
#     tmp_df.write.mode("overwrite").json(
#         f"s3://slickdeals-etl-bucket/data_warehouse/{dim_name}"
#     )


def assert_unique(df, columns, label):
    total = df.count()
    distinct = df.select(*columns).dropDuplicates().count()
    if total != distinct:
        raise ValueError(
            f"{label} failed uniqueness on {columns}: rows={total} distinct={distinct}"
        )


def assert_single_open_store(df):
    current = df.filter(F.col("end_date") == 99991231)
    assert_unique(current, ["store"], "dim_store open row")


def s3_uri(bucket, key):
    return f"s3://{bucket}/{key}"


def main(spark, bucket, run_date, run_hour, prev_date, prev_hour, raw_prefix, warehouse_prefix):
    spark.sparkContext._jsc.hadoopConfiguration().set(
        "mapreduce.fileoutputcommitter.marksuccessfuljobs", "false"
    )
    current_slickdeal_s3_path = s3_uri(
        bucket, f"{raw_prefix}/date={run_date}/hour={int(run_hour)}/deals.json"
    )
    deal_finder_s3_path = s3_uri(
        bucket,
        f"{warehouse_prefix}/dim_deal_finder/date={prev_date}/hour={int(prev_hour)}",
    )
    store_s3_path = s3_uri(
        bucket, f"{warehouse_prefix}/dim_store/date={prev_date}/hour={int(prev_hour)}"
    )
    df = spark.read.json(current_slickdeal_s3_path, multiLine=True)

    ### Dim Deal Finder
    try:
        dim_deal_finder_df = spark.read.parquet(deal_finder_s3_path)
    except:
        schema = StructType(
            [
                StructField("deal_finder_key", IntegerType(), True),
                StructField("deal_finder", StringType(), True),
            ]
        )
        dim_deal_finder_df = spark.createDataFrame([], schema)

    dim_deal_finder_df = get_dim_deal_finder(df, dim_deal_finder_df)
    print("final dim deal finder")
    dim_deal_finder_df.show()
    assert_unique(dim_deal_finder_df, ["deal_finder_key"], "dim_deal_finder")
    assert_unique(dim_deal_finder_df, ["deal_finder"], "dim_deal_finder")
    # write_dim_file(dim_deal_finder_df, "dim_deal_finder")
    dim_deal_finder_df.write.mode("overwrite").parquet(
        s3_uri(
            bucket,
            f"{warehouse_prefix}/dim_deal_finder/date={run_date}/hour={int(run_hour)}",
        )
    )

    ### Dim Store
    try:
        dim_store = spark.read.parquet(store_s3_path)
    except:
        schema = StructType(
            [
                StructField("store_key", IntegerType(), True),
                StructField("store", StringType(), True),
                StructField("store_address", StringType(), True),
                StructField("start_date", IntegerType(), True),
                StructField("end_date", IntegerType(), True),
            ]
        )
        dim_store = spark.createDataFrame([], schema)

    dim_store = get_dim_store(df, dim_store)
    print("final dim store")
    dim_store.show()
    assert_unique(dim_store, ["store_key"], "dim_store")
    assert_single_open_store(dim_store)
    # write_dim_file(dim_store, "dim_store")
    dim_store.write.mode("overwrite").parquet(
        s3_uri(
            bucket, f"{warehouse_prefix}/dim_store/date={run_date}/hour={int(run_hour)}"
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

    spark = SparkSession.builder.appName("slickdeal_spark_dim_job").getOrCreate()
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
