# Databricks notebook source
# MAGIC %md
# MAGIC # Camada Gold - Indicador Criança Alfabetizada
# MAGIC
# MAGIC Este notebook lê a camada **Silver** (já limpa, padronizada e com batch +
# MAGIC streaming unidos) e gera os datasets analíticos finais da camada **Gold**,
# MAGIC prontos para dashboards, análises estatísticas e treinamento de modelos.
# MAGIC
# MAGIC O indicador de alfabetização usado aqui é **calculado a partir dos microdados de
# MAGIC alunos** (`silver.alfabetizacao.alunos`), e não copiado de uma coluna pronta -
# MAGIC assim, cada vez que um novo evento de streaming chega e passa pela Silver, o
# MAGIC recálculo da Gold já reflete esse dado novo. É essa cadeia (streaming → Silver →
# MAGIC Gold) que dá sentido a ingestão quase em tempo real pedida no desafio.
# MAGIC
# MAGIC Tabelas geradas:
# MAGIC - `gold.alfabetizacao.indicador_municipio` - indicador por município e ano
# MAGIC - `gold.alfabetizacao.indicador_uf` - indicador por UF e ano
# MAGIC - `gold.alfabetizacao.indicador_brasil` - indicador nacional por ano (evolução temporal)
# MAGIC - `gold.alfabetizacao.comparacao_meta_resultado` - indicador calculado vs. meta oficial,
# MAGIC   nos três níveis, mostrando a distância até cada meta anual (2024-2030)

# COMMAND ----------

import os
import sys

from pyspark.sql import functions as F

# Ver comentário equivalente em src/silver/tratamento_silver.py: adiciona a
# raiz do repositório ao sys.path, necessário para importar quality/validacoes.py
# tanto rodando via Databricks Repos quanto via import direto no Workspace.
_caminho_notebook = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_raiz_repositorio = "/Workspace" + os.path.dirname(os.path.dirname(os.path.dirname(_caminho_notebook)))
if _raiz_repositorio not in sys.path:
    sys.path.insert(0, _raiz_repositorio)

from quality.validacoes import checar_duplicidade, checar_valores_ausentes, checar_chave_estrangeira, registrar_relatorio

CATALOGO_SILVER = "silver"
CATALOGO_GOLD = "gold"
SCHEMA = "alfabetizacao"

# CREATE SCHEMA só cria o schema dentro de um catálogo que já existe - o
# catálogo (nível acima, no Unity Catalog) precisa ser criado à parte.
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO_GOLD}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO_GOLD}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Base: alunos + localização do município
# MAGIC
# MAGIC A tabela `silver.alunos` tem várias linhas por município (uma por aluno), então
# MAGIC primeiro pegamos só as colunas de localização do município (uma linha por
# MAGIC `id_municipio`, sem repetição) e juntamos com os alunos. Essa é a base usada
# MAGIC para calcular o indicador em qualquer nível de agregação (município, UF, Brasil).

# COMMAND ----------

df_alunos_silver = spark.table(f"{CATALOGO_SILVER}.{SCHEMA}.alunos")

df_localizacao_municipio = (
    spark.table(f"{CATALOGO_SILVER}.{SCHEMA}.municipio")
    .select("id_municipio", "nome_municipio", "sigla_uf", "nome_uf", "nome_regiao")
    .dropDuplicates(["id_municipio"])
)

df_alunos_localizado = df_alunos_silver.join(df_localizacao_municipio, on="id_municipio", how="left")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Cálculo do indicador
# MAGIC
# MAGIC O indicador é sempre a mesma conta - percentual de alunos avaliados que
# MAGIC atingiram o ponto de corte de 743 pontos -, só muda o nível de agrupamento.
# MAGIC Por isso a lógica fica numa função só, reaproveitada para município, UF e Brasil.

# COMMAND ----------

def calcular_indicador(df, colunas_agrupamento):
    return (
        df.groupBy(*colunas_agrupamento)
        .agg(
            F.count("*").alias("total_alunos_avaliados"),
            F.sum(F.col("atingiu_ponto_corte").cast("int")).alias("total_alunos_alfabetizados"),
        )
        .withColumn(
            "taxa_alfabetizacao_calculada",
            F.round(F.col("total_alunos_alfabetizados") / F.col("total_alunos_avaliados") * 100, 2),
        )
    )


df_indicador_municipio = calcular_indicador(
    df_alunos_localizado,
    ["id_municipio", "nome_municipio", "sigla_uf", "nome_uf", "nome_regiao", "ano"],
)

df_indicador_uf = calcular_indicador(df_alunos_localizado, ["sigla_uf", "nome_uf", "nome_regiao", "ano"])

df_indicador_brasil = calcular_indicador(df_alunos_localizado, ["ano"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Gravação dos indicadores
# MAGIC
# MAGIC `indicador_municipio` é particionado por `sigla_uf`: é a tabela maior (uma linha
# MAGIC por município/ano) e consultas por estado são o filtro mais comum em dashboards
# MAGIC regionais. `indicador_uf` e `indicador_brasil` são pequenas (dezenas/poucas
# MAGIC linhas), então particionar geraria muitos arquivos pequenos sem ganho nenhum de
# MAGIC performance - por isso ficam sem partição.

# COMMAND ----------

df_indicador_municipio.write.format("delta").mode("overwrite").partitionBy("sigla_uf").saveAsTable(
    f"{CATALOGO_GOLD}.{SCHEMA}.indicador_municipio"
)
df_indicador_uf.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOGO_GOLD}.{SCHEMA}.indicador_uf")
df_indicador_brasil.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOGO_GOLD}.{SCHEMA}.indicador_brasil")

# OPTIMIZE + ZORDER só em indicador_municipio: é a tabela grande (uma linha
# por município/ano); indicador_uf e indicador_brasil são pequenas demais
# para o comando trazer qualquer ganho. Ordena por id_municipio/ano, as
# colunas mais usadas para localizar um registro específico ou comparar anos.
spark.sql(f"OPTIMIZE {CATALOGO_GOLD}.{SCHEMA}.indicador_municipio ZORDER BY (id_municipio, ano)")

print(f"indicador_municipio: {df_indicador_municipio.count()} linhas")
print(f"indicador_uf: {df_indicador_uf.count()} linhas")
print(f"indicador_brasil: {df_indicador_brasil.count()} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Comparação com as metas
# MAGIC
# MAGIC Junta o indicador calculado de cada nível com as metas oficiais
# MAGIC (`silver.metas`), gerando uma linha por combinação de local x ano da meta
# MAGIC (2024 a 2030) - isso permite ver, para qualquer município/UF/Brasil, a
# MAGIC distância atual até cada meta da trajetória, não só a mais próxima.
# MAGIC
# MAGIC O indicador calculado não é aberto por rede de ensino (o cálculo usa todos os
# MAGIC alunos avaliados do local), enquanto a meta pode ter uma linha por rede -
# MAGIC por isso a mesma taxa calculada é comparada com a meta de cada rede.

# COMMAND ----------

df_metas_silver = spark.table(f"{CATALOGO_SILVER}.{SCHEMA}.metas")


def comparar_com_meta(df_indicador, df_metas, colunas_join, abrangencia):
    # df_metas vem da união de Brasil/UF/Município (allowMissingColumns=True),
    # então toda linha carrega tanto "sigla_uf" quanto "id_municipio" (nula
    # quando não se aplica àquele nível) - sem descartar a que não é chave do
    # join, ela colidiria com a coluna de mesmo nome já presente no indicador.
    # "ano" também é descartada pelo mesmo motivo (colide com o "ano" do
    # indicador, que já identifica a que medição a linha se refere).
    colunas_geo_nao_usadas = {"sigla_uf", "id_municipio"} - set(colunas_join)
    df_metas_filtrado = (
        df_metas
        .filter(F.col("abrangencia") == abrangencia)
        .drop("ano", *colunas_geo_nao_usadas)
    )

    return (
        df_indicador
        .join(df_metas_filtrado, on=colunas_join, how="inner")
        .withColumn("diferenca_percentual", F.round(F.col("taxa_alfabetizacao_calculada") - F.col("meta_percentual"), 2))
        .withColumn("atingiu_meta", F.col("taxa_alfabetizacao_calculada") >= F.col("meta_percentual"))
        .withColumn("abrangencia", F.lit(abrangencia))
    )


df_comparacao_municipio = comparar_com_meta(
    df_indicador_municipio, df_metas_silver, colunas_join=["id_municipio"], abrangencia="municipio"
)

df_comparacao_uf = comparar_com_meta(
    df_indicador_uf, df_metas_silver, colunas_join=["sigla_uf"], abrangencia="uf"
)

# Brasil não tem uma coluna de chave para o join (só existe um "local"), então
# a junção é feita direto contra as metas nacionais.
df_comparacao_brasil = (
    df_indicador_brasil
    .crossJoin(df_metas_silver.filter(F.col("abrangencia") == "brasil").drop("ano"))
    .withColumn("diferenca_percentual", F.round(F.col("taxa_alfabetizacao_calculada") - F.col("meta_percentual"), 2))
    .withColumn("atingiu_meta", F.col("taxa_alfabetizacao_calculada") >= F.col("meta_percentual"))
    .withColumn("abrangencia", F.lit("brasil"))
)

df_comparacao_meta_resultado = (
    df_comparacao_municipio
    .unionByName(df_comparacao_uf, allowMissingColumns=True)
    .unionByName(df_comparacao_brasil, allowMissingColumns=True)
)

df_comparacao_meta_resultado.write.format("delta").mode("overwrite").partitionBy("abrangencia").saveAsTable(
    f"{CATALOGO_GOLD}.{SCHEMA}.comparacao_meta_resultado"
)

print(f"comparacao_meta_resultado: {df_comparacao_meta_resultado.count()} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Checagens de qualidade
# MAGIC
# MAGIC Mesma abordagem da camada Silver: roda as checagens e grava o resultado em
# MAGIC `quality.alfabetizacao.relatorio_qualidade`, junto com o histórico da Silver.

# COMMAND ----------

resultados_qualidade_gold = [
    checar_duplicidade(df_indicador_municipio, ["id_municipio", "ano"], "gold.indicador_municipio"),
    checar_valores_ausentes(df_indicador_municipio, ["taxa_alfabetizacao_calculada"], "gold.indicador_municipio"),
    checar_chave_estrangeira(df_indicador_municipio, df_localizacao_municipio, "id_municipio", "gold.indicador_municipio"),
    checar_duplicidade(df_indicador_uf, ["sigla_uf", "ano"], "gold.indicador_uf"),
    # "ano" (ano da medição, ex: 2023 ou 2024) entra na chave junto com
    # "ano_meta" (o ano da meta comparada) - a fonte de alunos tem mais de uma
    # edição/ano de avaliação, e cada uma é comparada contra as 7 metas
    # (2024-2030), então é esperado ter várias linhas por local/rede.
    checar_duplicidade(
        df_comparacao_meta_resultado,
        ["abrangencia", "id_municipio", "sigla_uf", "ano", "ano_meta", "rede"],
        "gold.comparacao_meta_resultado",
    ),
]

resultados_qualidade_gold_flat = []
for resultado in resultados_qualidade_gold:
    if isinstance(resultado, list):
        resultados_qualidade_gold_flat.extend(resultado)
    else:
        resultados_qualidade_gold_flat.append(resultado)

registrar_relatorio(spark, resultados_qualidade_gold_flat, camada="gold")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Próximos passos
# MAGIC
# MAGIC Com a Gold pronta, essas tabelas já podem alimentar dashboards (ex: Databricks
# MAGIC SQL) e servir de base para os modelos de IA descritos no README - por exemplo,
# MAGIC usando `indicador_municipio` + `comparacao_meta_resultado` como features para
# MAGIC prever quais municípios têm maior risco de não atingir a meta de 2030.
