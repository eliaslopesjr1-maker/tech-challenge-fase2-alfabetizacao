# Databricks notebook source
# MAGIC %md
# MAGIC # Tratamento Silver - Indicador Criança Alfabetizada
# MAGIC
# MAGIC Este notebook lê as tabelas cruas da camada **Bronze** e produz versões limpas,
# MAGIC padronizadas e já integradas (juntadas) na camada **Silver**.
# MAGIC
# MAGIC O que é feito aqui:
# MAGIC - Padronizar nomes de colunas que estavam diferentes entre tabelas
# MAGIC - Remover linhas duplicadas
# MAGIC - Tratar valores ausentes
# MAGIC - Juntar as tabelas de UF e Município com seus respectivos diretórios (nome oficial, região)
# MAGIC - Reorganizar as tabelas de metas, que hoje têm uma coluna por ano, para o formato
# MAGIC   "uma linha por ano" - isso facilita bastante comparar a evolução do indicador depois

# COMMAND ----------

import os
import sys

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Para importar quality/validacoes.py é preciso que a raiz do repositório esteja
# no sys.path. Isso acontece sozinho quando o notebook roda dentro de um
# Databricks Repo, mas não quando o arquivo é importado direto no Workspace -
# por isso a raiz é adicionada manualmente aqui, a partir do caminho deste
# próprio notebook (.../<raiz>/src/silver/tratamento_silver), o que funciona
# nos dois casos.
_caminho_notebook = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_raiz_repositorio = "/Workspace" + os.path.dirname(os.path.dirname(os.path.dirname(_caminho_notebook)))
if _raiz_repositorio not in sys.path:
    sys.path.insert(0, _raiz_repositorio)

from quality.validacoes import checar_duplicidade, checar_valores_ausentes, checar_chave_estrangeira, registrar_relatorio

CATALOGO_BRONZE = "bronze"
CATALOGO_SILVER = "silver"
SCHEMA = "alfabetizacao"

# CREATE SCHEMA só cria o schema dentro de um catálogo que já existe - o
# catálogo (nível acima, no Unity Catalog) precisa ser criado à parte.
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO_SILVER}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO_SILVER}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. UF
# MAGIC
# MAGIC A tabela de indicadores por UF usa a coluna `sigla_uf`, enquanto o diretório de UF
# MAGIC usa apenas `sigla`. Aqui os dois nomes são unificados para `sigla_uf` antes do `join`.

# COMMAND ----------

def padronizar_e_juntar(df_indicadores, df_diretorio, coluna_join, colunas_dedup):
    """Remove colunas repetidas entre indicadores e diretorio (evita erro de
    coluna duplicada no join), remove duplicados e junta as duas tabelas."""
    colunas_repetidas = (set(df_diretorio.columns) & set(df_indicadores.columns)) - {coluna_join}
    if colunas_repetidas:
        df_indicadores = df_indicadores.drop(*colunas_repetidas)

    return (
        df_indicadores
        .dropDuplicates(colunas_dedup)
        .join(df_diretorio, on=coluna_join, how="left")
    )


df_uf_indicadores = spark.table(f"{CATALOGO_BRONZE}.{SCHEMA}.uf")

df_uf_diretorio = (
    spark.table(f"{CATALOGO_BRONZE}.{SCHEMA}.diretorio_uf")
    .withColumnRenamed("sigla", "sigla_uf")
    .withColumnRenamed("nome", "nome_uf")
    .select("sigla_uf", "nome_uf", "regiao")
)

df_uf_silver = padronizar_e_juntar(
    df_uf_indicadores, df_uf_diretorio,
    coluna_join="sigla_uf", colunas_dedup=["sigla_uf", "ano", "rede", "serie"],
)

df_uf_silver.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOGO_SILVER}.{SCHEMA}.uf")
print(f"uf: {spark.table(f'{CATALOGO_SILVER}.{SCHEMA}.uf').count()} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Município
# MAGIC
# MAGIC Mesma lógica: junta os indicadores por município com o diretório, que traz o nome
# MAGIC oficial do município, a UF e a região. O `id_municipio` (código do IBGE) é a chave
# MAGIC que conecta as duas tabelas, e já vem no mesmo formato nas duas - não precisou de
# MAGIC ajuste aqui.

# COMMAND ----------

df_municipio_indicadores = spark.table(f"{CATALOGO_BRONZE}.{SCHEMA}.municipio")

df_municipio_diretorio = (
    spark.table(f"{CATALOGO_BRONZE}.{SCHEMA}.diretorio_municipio")
    .select("id_municipio", "nome", "sigla_uf", "nome_uf", "nome_regiao")
    .withColumnRenamed("nome", "nome_municipio")
)

df_municipio_silver = padronizar_e_juntar(
    df_municipio_indicadores, df_municipio_diretorio,
    coluna_join="id_municipio", colunas_dedup=["id_municipio", "ano", "rede", "serie"],
)

df_municipio_silver.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOGO_SILVER}.{SCHEMA}.municipio")
print(f"municipio: {spark.table(f'{CATALOGO_SILVER}.{SCHEMA}.municipio').count()} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Metas de alfabetização (Brasil, UF e Município)
# MAGIC
# MAGIC As três tabelas de meta trazem uma coluna separada para cada ano
# MAGIC (`meta_alfabetizacao_2024`, `meta_alfabetizacao_2025`, ..., `meta_alfabetizacao_2030`).
# MAGIC Isso é bom para leitura rápida, mas ruim para comparar a evolução ao longo do tempo.
# MAGIC
# MAGIC Por isso, aqui elas são "desempilhadas": cada ano vira uma linha própria, com uma
# MAGIC coluna `abrangencia` indicando se aquela meta é nacional, estadual ou municipal.
# MAGIC
# MAGIC A fonte publica mais de uma **edição** da meta ao longo do tempo (ex: uma
# MAGIC revisão em 2023 e outra em 2024 para o mesmo município/rede - confirmado
# MAGIC direto no BigQuery: a tabela de metas por município tem exatamente o dobro de
# MAGIC linhas esperado, uma edição de 2023 e outra de 2024). Antes de desempilhar,
# MAGIC mantemos só a edição mais recente por local/rede - senão a mesma meta
# MAGIC apareceria duas vezes (uma por edição) depois do desempilhamento.

# COMMAND ----------

COLUNAS_META = [f"meta_alfabetizacao_{ano}" for ano in range(2024, 2031)]


def manter_edicao_mais_recente(df, colunas_chave):
    """Quando a fonte publicou mais de uma edição da meta para o mesmo
    local/rede (colunas_chave + rede), mantém só a linha com o maior `ano`."""
    janela_edicao = Window.partitionBy(*colunas_chave, "rede").orderBy(F.col("ano").desc())
    return (
        df.withColumn("_ordem_edicao", F.row_number().over(janela_edicao))
        .filter(F.col("_ordem_edicao") == 1)
        .drop("_ordem_edicao")
    )


def desempilhar_metas(df, abrangencia, colunas_chave):
    """Transforma as colunas meta_alfabetizacao_2024..2030 em uma linha por ano."""
    df = manter_edicao_mais_recente(df, colunas_chave)
    pares = ", ".join([f"'{c.split('_')[-1]}', {c}" for c in COLUNAS_META])
    expressao_stack = f"stack({len(COLUNAS_META)}, {pares}) as (ano_meta, meta_percentual)"

    return (
        df.selectExpr(*colunas_chave, "ano", "rede", "taxa_alfabetizacao", expressao_stack)
        .withColumn("ano_meta", F.col("ano_meta").cast("int"))
        .withColumn("abrangencia", F.lit(abrangencia))
    )


df_meta_brasil = desempilhar_metas(
    spark.table(f"{CATALOGO_BRONZE}.{SCHEMA}.meta_alfabetizacao_brasil"),
    abrangencia="brasil",
    colunas_chave=[],
)

df_meta_uf = desempilhar_metas(
    spark.table(f"{CATALOGO_BRONZE}.{SCHEMA}.meta_alfabetizacao_uf"),
    abrangencia="uf",
    colunas_chave=["sigla_uf"],
)

df_meta_municipio = desempilhar_metas(
    spark.table(f"{CATALOGO_BRONZE}.{SCHEMA}.meta_alfabetizacao_municipio"),
    abrangencia="municipio",
    colunas_chave=["id_municipio"],
)

# Junta as tres. allowMissingColumns=True preenche automaticamente com nulo
# a coluna de chave que nao existe em cada tabela (ex: meta nacional nao tem
# sigla_uf nem id_municipio) - nao precisa criar essas colunas na mao.
df_metas_silver = (
    df_meta_brasil
    .unionByName(df_meta_uf, allowMissingColumns=True)
    .unionByName(df_meta_municipio, allowMissingColumns=True)
    .dropDuplicates()
)

df_metas_silver.write.format("delta").mode("overwrite").partitionBy("abrangencia").saveAsTable(f"{CATALOGO_SILVER}.{SCHEMA}.metas")
print(f"metas: {spark.table(f'{CATALOGO_SILVER}.{SCHEMA}.metas').count()} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Alunos
# MAGIC
# MAGIC Aqui o tratamento é:
# MAGIC - Unir os dados históricos (ingestão batch) com os eventos mais recentes (ingestão
# MAGIC   streaming), para que a Silver - e tudo que vem depois dela - reflita as duas fontes
# MAGIC - Garantir que a proficiência seja numérica (evita comparação errada tipo texto)
# MAGIC - Descartar linhas sem proficiência (não dá pra saber se o aluno foi alfabetizado sem essa nota)
# MAGIC - Remover duplicidade de aluno no mesmo ano de forma **determinística**: se houver
# MAGIC   mais de uma nota válida para o mesmo aluno/ano (ex: reaplicação de prova, ou o
# MAGIC   mesmo aluno aparecendo tanto no batch quanto no streaming), fica sempre a de maior
# MAGIC   peso amostral - e o resultado não muda entre execuções
# MAGIC - Criar a coluna `atingiu_ponto_corte`, aplicando a regra oficial do desafio:
# MAGIC   proficiência maior ou igual a **743 pontos** = criança alfabetizada. Essa é a
# MAGIC   definição usada pelo próprio Inep para calcular o Indicador Criança Alfabetizada.

# COMMAND ----------

PONTO_DE_CORTE_ALFABETIZACAO = 743

TABELA_ALUNOS_STREAMING = f"{CATALOGO_BRONZE}.{SCHEMA}.alunos_streaming"

df_alunos_batch = spark.table(f"{CATALOGO_BRONZE}.{SCHEMA}.alunos")

# A tabela de streaming só existe depois que o notebook ingestao_streaming.py
# processar pelo menos um evento - por isso a checagem antes de juntar. As duas
# tabelas têm colunas um pouco diferentes (ex: timestamp_evento só existe no
# streaming), então o allowMissingColumns preenche com nulo o que faltar em
# cada lado, em vez de dar erro.
if spark.catalog.tableExists(TABELA_ALUNOS_STREAMING):
    df_alunos_streaming = spark.table(TABELA_ALUNOS_STREAMING)
    df_alunos_bronze = df_alunos_batch.unionByName(df_alunos_streaming, allowMissingColumns=True)
    print(f"alunos: {df_alunos_batch.count()} linha(s) do batch + {df_alunos_streaming.count()} linha(s) do streaming")
else:
    df_alunos_bronze = df_alunos_batch
    print("alunos: tabela de streaming ainda não existe, seguindo só com os dados do batch")

df_alunos_bronze = df_alunos_bronze.withColumn("proficiencia", F.col("proficiencia").cast("double"))

qtd_antes = df_alunos_bronze.count()

janela_desempate = Window.partitionBy("id_aluno", "ano").orderBy(
    F.col("peso_aluno").desc_nulls_last(), F.col("proficiencia").desc_nulls_last()
)

df_alunos_silver = (
    df_alunos_bronze
    .filter(F.col("proficiencia").isNotNull())
    .withColumn("_ordem_desempate", F.row_number().over(janela_desempate))
    .filter(F.col("_ordem_desempate") == 1)
    .drop("_ordem_desempate")
    .withColumn("atingiu_ponto_corte", F.col("proficiencia") >= PONTO_DE_CORTE_ALFABETIZACAO)
)

# overwriteSchema é necessário porque essa tabela é recalculada do zero a cada
# execução, e o schema pode variar entre execuções (ex: só tem a coluna
# timestamp_evento quando existem dados de streaming unidos ao batch).
df_alunos_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("ano").saveAsTable(f"{CATALOGO_SILVER}.{SCHEMA}.alunos")

# OPTIMIZE compacta os arquivos pequenos gerados pelo overwrite em arquivos
# maiores, e o ZORDER BY organiza fisicamente os dados por id_municipio -
# a coluna mais usada em filtros e joins (Gold, checagens de qualidade) -
# para que consultas que filtram por município leiam menos dados.
spark.sql(f"OPTIMIZE {CATALOGO_SILVER}.{SCHEMA}.alunos ZORDER BY (id_municipio)")

qtd_depois = spark.table(f"{CATALOGO_SILVER}.{SCHEMA}.alunos").count()
print(f"alunos: {qtd_antes} linhas na Bronze -> {qtd_depois} linhas na Silver "
      f"({qtd_antes - qtd_depois} descartadas por duplicidade ou falta de nota)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Checagens de qualidade
# MAGIC
# MAGIC Usa as funções de `quality/validacoes.py` para checar duplicidade, valores
# MAGIC ausentes e chaves de relacionamento entre as tabelas recém-geradas. O resultado
# MAGIC de cada checagem é gravado em `quality.alfabetizacao.relatorio_qualidade`, que
# MAGIC vira o histórico usado para monitorar a pipeline (uma checagem que passou a
# MAGIC falhar entre uma execução e outra é um sinal de problema na fonte ou no código).

# COMMAND ----------

resultados_qualidade_silver = [
    checar_duplicidade(df_uf_silver, ["sigla_uf", "ano", "rede", "serie"], "silver.uf"),
    checar_valores_ausentes(df_uf_silver, ["nome_uf"], "silver.uf"),
    checar_duplicidade(df_municipio_silver, ["id_municipio", "ano", "rede", "serie"], "silver.municipio"),
    checar_valores_ausentes(df_municipio_silver, ["nome_municipio"], "silver.municipio"),
    checar_chave_estrangeira(df_alunos_silver, df_municipio_diretorio, "id_municipio", "silver.alunos"),
    checar_valores_ausentes(df_alunos_silver, ["proficiencia"], "silver.alunos"),
    checar_duplicidade(df_metas_silver, ["abrangencia", "sigla_uf", "id_municipio", "rede", "ano_meta"], "silver.metas"),
]

# checar_valores_ausentes devolve uma lista (uma checagem por coluna) - achata
# tudo numa lista só antes de gravar o relatório.
resultados_qualidade_silver_flat = []
for resultado in resultados_qualidade_silver:
    if isinstance(resultado, list):
        resultados_qualidade_silver_flat.extend(resultado)
    else:
        resultados_qualidade_silver_flat.append(resultado)

registrar_relatorio(spark, resultados_qualidade_silver_flat, camada="silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Próximos passos
# MAGIC
# MAGIC Com Silver pronta (já refletindo batch + streaming), a camada **Gold** vai
# MAGIC combinar `alunos` + `municipio` + `metas` para gerar os datasets finais de
# MAGIC análise: indicador de alfabetização por município, comparação entre meta e
# MAGIC resultado real, e evolução do indicador ao longo dos anos.
