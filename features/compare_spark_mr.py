"""Checks that the MapReduce job gives the same values as the Spark job.

Joins both outputs on the URL and counts, for every MapReduce column, how many
rows have a different value than in Spark. All counts should be 0.

    spark-submit features/compare_spark_mr.py --spark /data/features --mr /data/features_mr
"""
import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# same order as COLUMNS in mapreduce/features_mapper.py
MR_COLUMNS = ["url_length", "host_length", "path_length", "query_length",
              "num_dots", "num_hyphens", "num_digits", "num_at", "num_question",
              "num_equals", "num_percent", "num_double_slash", "num_subdomains", "num_params"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--spark", default="/data/features")
    parser.add_argument("--mr", default="/data/features_mr")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("compare_spark_mr").getOrCreate()

    # MapReduce output is text: url, label, then the features, separated by tabs
    parts = F.split(F.col("value"), "\t")
    mr = spark.read.text(args.mr).select(
        parts[0].alias("url"),
        *[parts[i + 2].cast("int").alias("mr_" + c) for i, c in enumerate(MR_COLUMNS)])

    sp = spark.read.parquet(args.spark).select("url", *MR_COLUMNS)
    joined = sp.join(mr, "url", "inner")

    total_spark, total_mr, total_joined = sp.count(), mr.count(), joined.count()
    print(f"rows in Spark output:     {total_spark}")
    print(f"rows in MapReduce output: {total_mr}")
    print(f"rows matched on url:      {total_joined}")

    diffs = joined.select([F.sum((~F.col(c).eqNullSafe(F.col("mr_" + c))).cast("int")).alias(c)
                           for c in MR_COLUMNS]).first().asDict()
    print()
    print(f"{'feature':<18} different rows")
    for c in MR_COLUMNS:
        print(f"{c:<18} {diffs[c] or 0}")

    ok = all((v or 0) == 0 for v in diffs.values()) and total_joined == total_mr
    print()
    print("RESULT: Spark and MapReduce match" if ok else "RESULT: there are differences, see above")
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
