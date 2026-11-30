import unittest
from pyspark.sql import SparkSession, functions as F, types as T
from quality import Rule, validate_schema, mark_duplicates, mark_reference, evaluate, summarize, split, require_pass


class QualityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("quality-tests")
                     .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_schema(self):
        df = self.spark.createDataFrame([(1,)], "id long")
        validate_schema(df, {"id": T.LongType()})
        with self.assertRaises(ValueError):
            validate_schema(df, {"id": T.StringType()})

    def test_rules_and_quarantine(self):
        df = self.spark.createDataFrame([(1, 10), (2, -1), (3, None)], "id long, amount long")
        rules = [Rule("positive", F.col("amount") > 0), Rule("required", F.col("amount").isNotNull())]
        marked = evaluate(df, rules)
        report = summarize(marked, rules)
        self.assertEqual((report.total, report.invalid), (3, 2))
        self.assertEqual(report.failures, {"positive": 2, "required": 1})
        good, bad = split(marked)
        self.assertEqual((good.count(), bad.count()), (1, 2))
        with self.assertRaises(ValueError):
            require_pass(report)

    def test_duplicate_and_reference(self):
        df = self.spark.createDataFrame([(1,), (1,), (2,), (None,)], "id long")
        ref = self.spark.createDataFrame([(1,), (1,)], "id long")
        marked = mark_reference(mark_duplicates(df, ["id"]), ref, "id")
        rules = [Rule("unique", ~F.col("_duplicate")), Rule("reference", F.col("_reference_exists"))]
        report = summarize(evaluate(marked, rules), rules)
        self.assertEqual(report.total, 4)
        self.assertEqual(report.failures, {"unique": 2, "reference": 2})

    def test_tolerance_and_empty(self):
        df = self.spark.createDataFrame([(1,), (0,)], "id long")
        rules = [Rule("positive", F.col("id") > 0, tolerance=0.5), Rule("advisory", F.lit(False), critical=False)]
        require_pass(summarize(evaluate(df, rules), rules))
        report = summarize(evaluate(df.limit(0), rules), rules)
        self.assertEqual((report.total, report.invalid, report.blocked), (0, 0, ()))

    def test_invalid_config(self):
        df = self.spark.range(1)
        with self.assertRaises(ValueError):
            evaluate(df, [Rule("x", F.lit(True), tolerance=2)])
