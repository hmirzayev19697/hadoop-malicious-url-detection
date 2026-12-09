"""Smallest useful PySpark job, and a template for the team's real jobs.

Every job in this project should take its input and output paths as arguments,
so the scalability experiments can run it on different data sizes:

    spark-submit infra/examples/hello_spark.py --output /tmp/smoke/hello
    spark-submit infra/examples/hello_spark.py --input /data/clean --output /tmp/out
"""
import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", help="Parquet with a 'url' column; omit to use built-in test URLs")
    parser.add_argument("--output", required=True, help="HDFS folder to write Parquet to")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("hello_spark").getOrCreate()
    start = time.time()

    if args.input:
        df = spark.read.parquet(args.input)
    else:
        rows = [
            ("https://www.google.com/search?q=hadoop", 0),
            ("http://paypal-login-verify.xyz/account/update", 1),
            ("http://192.168.10.5/bank/signin.php", 1),
            ("https://en.wikipedia.org/wiki/Apache_Hadoop", 0),
        ]
        df = spark.createDataFrame(rows, ["url", "label"])

    out = df.withColumn("url_length", F.length("url")) \
            .withColumn("num_dots", F.length("url") - F.length(F.regexp_replace("url", r"\.", "")))
    out.write.mode("overwrite").parquet(args.output)

    back = spark.read.parquet(args.output)
    print(f"[hello_spark] wrote and read back {back.count()} rows in {time.time() - start:.1f}s")
    back.show(5, truncate=60)
    spark.stop()


if __name__ == "__main__":
    main()
