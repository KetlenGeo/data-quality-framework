"""Cenários de pedidos fictícios com defeitos determinísticos e sobreposição controlada."""
from pyspark.sql import SparkSession, DataFrame, functions as F, types as T
from quality import Rule, validate_schema, mark_duplicates, mark_reference


def orders(spark: SparkSession, size: int) -> tuple[DataFrame, DataFrame]:
    if size < 100 or size % 100:
        raise ValueError("O volume deve ser múltiplo de 100.")
    n = max(100, size // 10)
    source = spark.range(size).withColumnRenamed("id", "row_id")
    i = F.col("row_id")
    bucket = i % 100
    df = source.select(
        "row_id",
        F.when(bucket == 1, i - 1).otherwise(i).alias("order_id"),
        F.when(bucket == 2, F.lit(n)).otherwise(F.when(i % 10 < 7, F.lit(0)).otherwise(i % n)).alias("customer_id"),
        (i % 250).alias("product_id"),
        F.date_add(F.lit("2025-01-01").cast("date"), (i % 365).cast("int")).alias("order_date"),
        F.when(bucket == 3, F.lit(None).cast("string")).otherwise(F.concat(F.lit("pedido-"), i)).alias("description"),
        F.when(bucket == 4, F.lit(-1)).otherwise(i % 8 + 1).cast("int").alias("quantity"),
        ((i % 9999 + 100) / 100).cast("decimal(12,2)").alias("unit_price"),
        F.when(bucket == 5, "UNKNOWN").otherwise(F.element_at(F.array(F.lit("PAID"), F.lit("OPEN"), F.lit("CANCELLED")), (i % 3 + 1).cast("int"))).alias("status"),
        F.when(bucket == 6, "XX").otherwise("BR").alias("country"),
        F.concat(F.lit("canal-"), i % 4).alias("channel"),
        F.concat(F.lit("loja-"), i % 30).alias("store"),
        F.when(bucket == 7, F.lit(None).cast("string")).otherwise(F.concat(F.lit("ref-"), i)).alias("payment_ref"),
    )
    customers = spark.range(n).withColumnRenamed("id", "customer_id")
    return df, customers


def prepare(df: DataFrame, customers: DataFrame) -> DataFrame:
    validate_schema(df, {"order_id": T.LongType(), "customer_id": T.LongType(),
                         "quantity": T.IntegerType(), "unit_price": T.DecimalType(12, 2),
                         "order_date": T.DateType()})
    return mark_reference(mark_duplicates(df, ["order_id"]), customers, "customer_id")


def rules() -> list[Rule]:
    return [
        Rule("unique_order", ~F.col("_duplicate")),
        Rule("customer_reference", F.col("_reference_exists")),
        Rule("description_required", F.col("description").isNotNull()),
        Rule("positive_quantity", F.col("quantity") > 0),
        Rule("valid_status", F.col("status").isin("PAID", "OPEN", "CANCELLED")),
        Rule("valid_country", F.col("country") == "BR"),
        Rule("payment_reference", F.col("payment_ref").isNotNull()),
        Rule("positive_price", F.col("unit_price") > 0),
    ]


def expected(size: int) -> tuple[int, dict[str, int]]:
    k = size // 100
    return 8 * k, dict(zip(
        ("unique_order", "customer_reference", "description_required", "positive_quantity",
         "valid_status", "valid_country", "payment_reference", "positive_price"),
        (2*k, k, k, k, k, k, k, 0)))
