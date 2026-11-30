"""Compara agregação consolidada com uma ação por regra."""
import argparse
import json
from statistics import median
from time import perf_counter
from pyspark.sql import SparkSession, functions as F
from quality import Rule, evaluate, summarize


def measure(spark, n, repeats):
    df = spark.range(n).select("id", (F.col("id") % 101).alias("amount")).cache()
    df.count()
    rules = [Rule(f"rule_{i}", F.col("amount") % i != 0) for i in (2, 3, 5, 7, 11)]
    def consolidated():
        return summarize(evaluate(df, rules), rules).failures
    def separate():
        return {r.name: df.where(~F.coalesce(r.predicate, F.lit(False))).count() for r in rules}
    try:
        if consolidated() != separate():
            raise RuntimeError("Resultados divergentes.")
        methods = {"consolidated": consolidated, "separate": separate}
        samples = {name: [] for name in methods}
        for i in range(repeats):
            for name in (list(methods) if i % 2 == 0 else list(reversed(methods))):
                start = perf_counter()
                methods[name]()
                samples[name].append(perf_counter() - start)
        return {"rows": n, "samples_seconds": samples, "median_seconds": {k: median(v) for k,v in samples.items()}}
    finally:
        df.unpersist()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--sizes", nargs="+", type=int, default=[10000, 100000, 1000000])
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if min(args.sizes) <= 0 or args.repeats <= 0:
        parser.error("Parâmetros devem ser positivos.")
    spark = (SparkSession.builder.master("local[2]").appName("quality-benchmark")
             .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").getOrCreate())
    try:
        spark.sparkContext.setLogLevel("ERROR")
        print(json.dumps({"spark": spark.version, "master": spark.sparkContext.master}), flush=True)
        for n in args.sizes:
            print(json.dumps(measure(spark, n, args.repeats)), flush=True)
    finally:
        spark.stop()
