"""Temporary stand-in for the cleaning job: turns the Kaggle malicious URL dataset
(malicious_phish.csv, columns url,type) into the clean format (url, label, source),
so the ML part can be tested before Ayla's /data/clean is ready.

    hdfs dfs -mkdir -p /data/raw/kaggle
    hdfs dfs -put downloads/kaggle/malicious_phish.csv /data/raw/kaggle/
    spark-submit ml/kaggle_to_clean.py --input /data/raw/kaggle/malicious_phish.csv --output /data/clean_kaggle
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="/data/raw/kaggle/malicious_phish.csv")
    parser.add_argument("--output", default="/data/clean_kaggle")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("kaggle_to_clean").getOrCreate()
    df = spark.read.csv(args.input, header=True, multiLine=True, escape='"')
    df = df.select(F.trim("url").alias("url"), F.lower(F.trim("type")).alias("type")) \
           .filter((F.col("url") != "") & F.col("type").isin("benign", "phishing", "malware", "defacement")) \
           .withColumn("label", (F.col("type") != "benign").cast("int")) \
           .withColumn("source", F.lit("kaggle")) \
           .dropDuplicates(["url"]) \
           .select("url", "label", "source")
    df.write.mode("overwrite").parquet(args.output)

    out = spark.read.parquet(args.output)
    print(f"[kaggle_to_clean] {out.count():,} URLs written to {args.output}")
    out.groupBy("label").count().show()
    spark.stop()


if __name__ == "__main__":
    main()
