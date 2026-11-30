"""Validação declarativa de DataFrames com expressões nativas do Spark."""
from dataclasses import dataclass
from collections.abc import Mapping, Sequence
from pyspark.sql import Column, DataFrame, Window, functions as F
from pyspark.sql.types import DataType


@dataclass(frozen=True)
class Rule:
    name: str
    predicate: Column
    tolerance: float = 0.0
    critical: bool = True


@dataclass(frozen=True)
class Report:
    total: int
    invalid: int
    failures: dict[str, int]
    blocked: tuple[str, ...]


def validate_schema(df: DataFrame, expected: Mapping[str, DataType]) -> None:
    actual = {field.name: field.dataType for field in df.schema}
    if len(actual) != len(df.columns):
        raise ValueError("Nomes de colunas duplicados.")
    errors = [name for name, dtype in expected.items() if actual.get(name) != dtype]
    if errors:
        raise ValueError(f"Colunas ausentes ou tipos incompatíveis: {errors}")


def mark_duplicates(df: DataFrame, keys: Sequence[str], marker: str = "_duplicate") -> DataFrame:
    if not keys or len(set(keys)) != len(keys) or not set(keys) <= set(df.columns):
        raise ValueError("Chaves de unicidade inválidas.")
    if marker in df.columns:
        raise ValueError("Coluna auxiliar já existente.")
    return df.withColumn(marker, F.count(F.lit(1)).over(Window.partitionBy(*keys)) > 1)


def mark_reference(df: DataFrame, reference: DataFrame, key: str, marker: str = "_reference_exists") -> DataFrame:
    if key not in df.columns or key not in reference.columns or marker in df.columns or marker == key:
        raise ValueError("Configuração de referência inválida.")
    if df.schema[key].dataType != reference.schema[key].dataType:
        raise ValueError("Tipos de chave incompatíveis.")
    lookup = reference.select(key).where(F.col(key).isNotNull()).distinct().withColumn(marker, F.lit(True))
    return df.join(lookup, key, "left").withColumn(marker, F.coalesce(F.col(marker), F.lit(False)))


def evaluate(df: DataFrame, rules: Sequence[Rule]) -> DataFrame:
    names = [r.name for r in rules]
    if not rules or len(set(names)) != len(names) or any(not n.strip() for n in names):
        raise ValueError("Informe regras com nomes únicos.")
    if any(not 0 <= r.tolerance <= 1 for r in rules):
        raise ValueError("Tolerância deve estar entre zero e um.")
    if "_violations" in df.columns:
        raise ValueError("Coluna de violações já existente.")
    failures = [F.when(~F.coalesce(r.predicate, F.lit(False)), F.lit(r.name)) for r in rules]
    return df.withColumn("_violations", F.filter(F.array(*failures), lambda x: x.isNotNull()))


def summarize(marked: DataFrame, rules: Sequence[Rule]) -> Report:
    expressions = [F.count("*"), F.count(F.when(F.size("_violations") > 0, 1))]
    expressions += [F.count(F.when(F.array_contains("_violations", r.name), 1)) for r in rules]
    row = marked.agg(*expressions).first()
    total, invalid = int(row[0]), int(row[1])
    failures = {r.name: int(row[i + 2]) for i, r in enumerate(rules)}
    blocked = tuple(r.name for r in rules if r.critical and total and failures[r.name] / total > r.tolerance)
    return Report(total, invalid, failures, blocked)


def split(marked: DataFrame) -> tuple[DataFrame, DataFrame]:
    return (marked.where(F.size("_violations") == 0).drop("_violations"),
            marked.where(F.size("_violations") > 0))


def require_pass(report: Report) -> None:
    if report.blocked:
        raise ValueError(f"Carga bloqueada por regras críticas: {report.blocked}")
