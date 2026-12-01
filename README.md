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

## Resultados do benchmark

Cinco testes funcionais aprovados e 18 medições concluídas no [GitHub Actions](https://github.com/KetlenGeo/data-quality-framework/actions/runs/46539016002), commit `003c5f7e9463458f3e30970b9a433b69c7868a62`.

Spark 4.0.1 em local[2], quatro partições de shuffle configuradas, dados fictícios em cache, cinco regras e três repetições por estratégia.

| Registros | Individual (s) | Consolidada (s) | Redução de tempo |
| ---: | ---: | ---: | ---: |
| 10000 | 0.388 | 0.152 | 60.9% |
| 100000 | 0.244 | 0.104 | 57.3% |
| 1000000 | 0.258 | 0.239 | 7.4% |

A agregação consolidada apresentou menor mediana nos três cenários. O ganho variou de acordo com o volume. As contagens por regra foram equivalentes; a estratégia consolidada também calcula o total e a quantidade de linhas inválidas. Os resultados refletem este ambiente local e não incluem leitura, escrita externa, validações de unicidade ou joins referenciais. Não implicam ganho universal em clusters.

[Amostras originais](benchmarks/resultados.jsonl).

## Validação com dados sintéticos representativos

Cenário de pedidos com 13 colunas, dimensão de clientes, distribuição desigual de chaves e inconsistências controladas. O teste funcional confirma 80 linhas inválidas entre mil, com contagens esperadas por regra, quarentena e bloqueio. O [GitHub Actions](https://github.com/KetlenGeo/data-quality-framework/actions/runs/46540335272) aprovou seis testes e executou os benchmarks básico e ampliado (18 medições cada), no commit `0e3c99a654838e00d28f45d8916fc6fe6d68e862`.

| Registros | Inválidos confirmados | Individual (s) | Consolidada (s) | Redução de tempo |
| ---: | ---: | ---: | ---: | ---: |
| 10000 | 800 | 0.853 | 0.222 | 73.9% |
| 100000 | 8000 | 0.782 | 0.209 | 73.3% |
| 1000000 | 80000 | 2.766 | 0.757 | 72.6% |

A comparação inclui janela de unicidade, join referencial e oito regras. Ambas as estratégias produziram as contagens esperadas em todas as repetições. A origem estava em cache, Spark 4.0.1 local[2], quatro partições de shuffle configuradas e AQE ativo. As estratégias usam políticas de cache diferentes; os tempos representam as abordagens completas, sem persistência externa. Consulte [metodologia](benchmarks/cenario-pedidos.md) e [medições originais](benchmarks/realistic-results.jsonl).

## Revisão de qualidade de código

A revisão funcional com Ruff e cobertura de testes foi concluída no [GitHub Actions](https://github.com/KetlenGeo/data-quality-framework/actions/runs/46547233310). Cobertura de linhas observada na revisão: 90%. A cobertura não comprova ausência de defeitos. A validação automática executa testes e análise estática em alterações de código; verificações de segurança e benchmarks podem ser acionadas manualmente em Actions. Os resultados históricos permanecem associados aos commits e ambientes originais.
