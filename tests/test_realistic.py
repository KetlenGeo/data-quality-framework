import unittest
from pyspark.sql import SparkSession
from quality import evaluate, summarize, split, require_pass
from scenarios import orders, prepare, rules, expected


class RealisticTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("realistic-tests")
                     .config("spark.sql.shuffle.partitions", "4")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_expected_defects(self):
        df, customers = orders(self.spark, 1000)
        checks = rules()
        marked = evaluate(prepare(df, customers), checks).cache()
        try:
            report = summarize(marked, checks)
            invalid, counts = expected(1000)
            self.assertEqual((report.total, report.invalid, report.failures), (1000, invalid, counts))
            valid, quarantine = split(marked)
            self.assertEqual(valid.count(), 920)
            self.assertEqual(quarantine.count(), 80)
            self.assertEqual(set(report.blocked), {k for k, v in counts.items() if v})
            with self.assertRaises(ValueError):
                require_pass(report)
        finally:
            marked.unpersist()
