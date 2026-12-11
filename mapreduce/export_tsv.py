"""Turns the clean Parquet data into plain text (url<TAB>label) for MapReduce.

Hadoop Streaming reads text lines, not Parquet, so we need this step first.

    spark-submit mapreduce/export_tsv.py --input /data/clean --output /data/clean_tsv
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="/data/clean")
    parser.add_argument("--output", default="/data/clean_tsv")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("export_tsv").getOrCreate()
    df = spark.read.parquet(args.input)

    # a tab or newline inside a URL would break the text format, so skip those rows
    df = df.filter(~F.col("url").rlike("[\t\r\n]"))
    lines = df.select(F.concat_ws("\t", "url", F.col("label").cast("string")).alias("value"))
    lines.write.mode("overwrite").text(args.output)

    print(f"[export_tsv] wrote {spark.read.text(args.output).count()} lines to {args.output}")
    spark.stop()


if __name__ == "__main__":
    main()
