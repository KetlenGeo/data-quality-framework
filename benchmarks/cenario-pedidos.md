# Cenário sintético de pedidos

O gerador independente cria pedidos com 13 colunas, incluindo datas, textos, decimais, identificadores e categorias, além de dimensão de clientes. A distribuição é determinística: a maior parte dos pedidos usa um cliente frequente, e sete posições distintas de cada bloco de 100 introduzem duplicidade, referência inexistente, descrição nula, quantidade negativa, status inválido, país inválido ou referência de pagamento nula. A duplicidade marca também o registro original. Assim, 8% das linhas são inválidas, com contagens esperadas independentes das regras Spark.

A validação funcional verifica as contagens, quarentena, registros válidos e bloqueio. O benchmark mede a preparação (janela e join), avaliação e resumo completo, comparando agregação única com contagens separadas sobre o resultado marcado em cache. A origem e dimensão são materializadas antes da medição; há aquecimento, três repetições, ordem alternada e comparação com resultados esperados. São estratégias completas com políticas de cache diferentes, não uma medição isolada de operadores. Não inclui leitura ou escrita externa; o conjunto usa distribuição sintética controlada e não reproduz a variabilidade completa de dados reais.

```bash
python benchmark_realistic.py --sizes 10000 100000 1000000 --repeats 3
```

A execução de validação produzirá os resultados medidos; nenhum valor foi estimado.
