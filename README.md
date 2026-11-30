# Data Quality Framework

Framework modular de qualidade de dados em PySpark com regras declarativas, métricas, quarentena e controle de criticidade. Exemplos exclusivamente fictícios.

## Arquitetura

```mermaid
flowchart LR
 A[DataFrame] --> B[Validação de esquema]
 B --> C[Unicidade e referências]
 C --> D[Regras declarativas]
 D --> E[Métricas consolidadas]
 D --> F[Registros válidos]
 D --> G[Quarentena]
 E --> H[Decisão de liberação]
```

## Decisões técnicas

- Validação de tipos sem coerção implícita.
- Regras nativas de completude, domínio e negócio, com resultado nulo tratado como falha.
- Unicidade por janela: todas as ocorrências de chaves duplicadas são marcadas.
- Integridade referencial com dimensão deduplicada, evitando multiplicação de registros; chaves nulas não correspondem.
- Quarentena preserva os registros e nomes das regras violadas.
- Métricas em uma agregação Spark; tolerância é a fração máxima de linhas inválidas por regra, com bloqueio quando excedida por regra crítica.
- Conjuntos vazios não bloqueiam automaticamente; a política de volume mínimo cabe ao consumidor.
- Persistência de quarentena e liberação efetiva do destino cabem ao pipeline consumidor, que deve chamar require_pass antes de publicar. Para reutilizar resultados em múltiplas ações, avaliar persistência e liberar cache após uso.

## Exemplo fictício

```python
from pyspark.sql import SparkSession, functions as F
from quality import Rule, evaluate, summarize, split, require_pass

spark = SparkSession.builder.master("local[2]").getOrCreate()
df = spark.createDataFrame([(1, 20), (2, -5)], "id long, amount long")
rules = [Rule("valor_positivo", F.col("amount") > 0, tolerance=0.5)]
marked = evaluate(df, rules).cache()
try:
    report = summarize(marked, rules)
    require_pass(report)
    valid, quarantine = split(marked)
    valid.show()
    quarantine.show()
finally:
    marked.unpersist()
    spark.stop()
```

## Validação e desempenho

Python 3.11, Java 17 e PySpark 4.0.1.

```bash
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
python benchmark.py
```

O benchmark compara cinco regras com contagens individuais versus agregação consolidada, em 10 mil, 100 mil e 1 milhão de registros. A estratégia consolidada também calcula total e quantidade de linhas inválidas. A origem fica em cache, há verificação de equivalência das contagens, aquecimento e alternância da ordem. São medições locais de Spark, sem leitura ou escrita externa.

Resultados serão incorporados após validação.
