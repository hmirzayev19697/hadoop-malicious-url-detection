"""Spark version of exactly what the MapReduce job does, for a fair Spark vs MapReduce race.

Same input as mapreduce/features_mapper.py (text lines "url<TAB>label"), same 14 features,
same output (text lines "url<TAB>label<TAB>feature1...feature14"), no extra steps.
The feature formulas are Basam's, imported from features/spark_features.py; Spark only
computes the columns that are selected, so the other 8 features are skipped.

    spark-submit features/spark_features_subset.py --input /data/clean_tsv --output /tmp/spark_subset
"""
import argparse
import os
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from features.spark_features import add_features  # noqa: E402

# same order as COLUMNS in mapreduce/features_mapper.py
MR_COLUMNS = ["url_length", "host_length", "path_length", "query_length",
              "num_dots", "num_hyphens", "num_digits", "num_at", "num_question",
              "num_equals", "num_percent", "num_double_slash", "num_subdomains", "num_params"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="text lines url<TAB>label (like the MapReduce input)")
    parser.add_argument("--output", required=True, help="text output folder")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("spark_features_subset").getOrCreate()
    start = time.time()

    parts = F.split(F.col("value"), "\t")
    df = spark.read.text(args.input).select(parts[0].alias("url"), parts[1].alias("label"))
    out = add_features(df).select(
        F.concat_ws("\t", "url", "label", *[F.col(c).cast("string") for c in MR_COLUMNS]).alias("value"))
    out.write.mode("overwrite").text(args.output)

    print(f"[spark_features_subset] finished in {time.time() - start:.1f}s, output in {args.output}")
    spark.stop()


if __name__ == "__main__":
    main()
