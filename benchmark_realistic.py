"""Benchmark de regras sobre dados de pedidos com junção e janela."""
import argparse
import json
import platform
from statistics import median
from time import perf_counter
from pyspark.sql import SparkSession, functions as F
from scenarios import orders, prepare, rules, expected
from quality import evaluate, summarize


def measure(spark: SparkSession, size: int, repeats: int) -> dict:
    df, customers = orders(spark, size)
    df, customers = df.cache(), customers.cache()
    df.count()
    customers.count()
    checks = rules()

    def consolidated():
        report = summarize(evaluate(prepare(df, customers), checks), checks)
        return report.total, report.invalid, report.failures

    def separate():
        marked = evaluate(prepare(df, customers), checks).cache()
        try:
            total = marked.count()
            invalid = marked.where(F.size("_violations") > 0).count()
            counts = {r.name: marked.where(F.array_contains("_violations", r.name)).count() for r in checks}
            return total, invalid, counts
        finally:
            marked.unpersist()

    invalid, counts = expected(size)
    target = (size, invalid, counts)
    methods = {"consolidated": consolidated, "separate": separate}
    samples = {name: [] for name in methods}
    try:
        for method in methods.values():
            if method() != target:
                raise RuntimeError("Divergência do resultado esperado no aquecimento.")
        for i in range(repeats):
            for name in (list(methods) if i % 2 == 0 else list(reversed(methods))):
                start = perf_counter()
                result = methods[name]()
                samples[name].append(perf_counter() - start)
                if result != target:
                    raise RuntimeError("Divergência do resultado esperado.")
        return {"rows": size, "expected_invalid": invalid, "failures": counts,
                "samples_seconds": samples,
                "median_seconds": {k: median(v) for k, v in samples.items()}}
    finally:
        df.unpersist()
        customers.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes", nargs="+", type=int, default=[10000, 100000, 1000000])
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.repeats < 1 or any(n < 100 or n % 100 for n in args.sizes):
        parser.error("Volumes múltiplos de 100 e repetições positivas.")
    spark = (SparkSession.builder.master("local[2]").appName("realistic-quality")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false").getOrCreate())
    try:
        spark.sparkContext.setLogLevel("ERROR")
        print(json.dumps({"spark": spark.version, "python": platform.python_version(),
                          "platform": platform.platform(), "master": spark.sparkContext.master,
                          "shuffle_partitions": 4, "aqe": spark.conf.get("spark.sql.adaptive.enabled")}), flush=True)
        for n in args.sizes:
            print(json.dumps(measure(spark, n, args.repeats)), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
