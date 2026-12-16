import socket
import sys

from pyspark.sql import SparkSession


def tag_worker(rows, expected_host):
    host = socket.gethostname()
    if host != expected_host:
        raise RuntimeError(f"Expected executor on {expected_host}, got {host}")
    for word, count in rows:
        yield host, word, count


def main(input_path, output_path, expected_worker=None):
    spark = SparkSession.builder.appName("RDD WordCount").getOrCreate()
    try:
        lines = spark.sparkContext.textFile(input_path)
        counts = (lines.flatMap(str.split)
                  .map(lambda word: (word, 1))
                  .reduceByKey(lambda left, right: left + right)
                  .sortByKey())
        if expected_worker:
            results = counts.mapPartitions(lambda rows: tag_worker(rows, expected_worker)).cache()
            results.map(lambda row: f"{row[1]}\t{row[2]}").saveAsTextFile(output_path)
            print(f"Driver on {socket.gethostname()} received WordCount results:", flush=True)
            for host, word, count in results.toLocalIterator():
                print(f"{word}\t{count}\t(executor: {host})", flush=True)
            return
        counts.map(lambda pair: f"{pair[0]}\t{pair[1]}").saveAsTextFile(output_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main(*sys.argv[1:])
