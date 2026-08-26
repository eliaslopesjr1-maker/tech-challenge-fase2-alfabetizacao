# Databricks notebook source
# MAGIC %md
# MAGIC # Ingestão Bronze - Indicador Criança Alfabetizada
# MAGIC
# MAGIC Este notebook baixa os dados originais da plataforma **Base dos Dados** e salva
# MAGIC uma cópia "crua" (sem nenhum tratamento) no Databricks. Essa é a camada **Bronze**
# MAGIC da Arquitetura Medalhão: aqui os dados ficam exatamente como vieram da fonte,
# MAGIC servindo como histórico e ponto de partida para as próximas camadas (Silver e Gold).
# MAGIC
# MAGIC As tabelas da Base dos Dados são views/tabelas públicas no projeto `basedosdados`
# MAGIC do BigQuery. Em vez do pacote Python `basedosdados` (que autentica abrindo um
# MAGIC navegador - inviável dentro de um cluster), a consulta é feita com o cliente
# MAGIC oficial `google-cloud-bigquery`, autenticado com uma service account dedicada
# MAGIC (sem acesso a nada além de rodar consultas de leitura no BigQuery).

# COMMAND ----------

# MAGIC %pip install google-cloud-bigquery google-cloud-bigquery-storage db-dtypes

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os

from google.cloud import bigquery
from google.oauth2 import service_account
from pyspark.sql.functions import current_timestamp, lit

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuração
# MAGIC
# MAGIC A Base dos Dados guarda os dados no Google BigQuery. Para consultar, é preciso
# MAGIC informar um projeto do Google Cloud (gratuito) que será "cobrado" pela consulta
# MAGIC (o Google dá 1 TB de consulta grátis por mês, o que é mais do que suficiente aqui).
# MAGIC
# MAGIC A autenticação usa a chave de uma service account guardada como secret do
# MAGIC Databricks (scope `tech-challenge-gcp`, secret `bigquery-key`) - nunca em texto
# MAGIC puro no notebook ou no repositório.

# COMMAND ----------

dbutils.widgets.text("billing_project_id", "", "ID do projeto Google Cloud")
billing_project_id = dbutils.widgets.get("billing_project_id")

CATALOGO_BRONZE = "bronze"
SCHEMA_BRONZE = "alfabetizacao"
PROJETO_BASE_DOS_DADOS = "basedosdados"

_chave_service_account = dbutils.secrets.get(scope="tech-challenge-gcp", key="bigquery-key")
_caminho_credenciais = "/tmp/gcp_bigquery_key.json"
with open(_caminho_credenciais, "w") as _arquivo_credenciais:
    _arquivo_credenciais.write(_chave_service_account)

credenciais_gcp = service_account.Credentials.from_service_account_file(_caminho_credenciais)
cliente_bigquery = bigquery.Client(project=billing_project_id, credentials=credenciais_gcp)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tabelas a ingerir
# MAGIC
# MAGIC Cada item da lista abaixo representa uma tabela original da Base dos Dados:
# MAGIC - `dataset_id` / `table_id`: identificam a tabela no BigQuery
# MAGIC - `nome_bronze`: nome que a tabela vai ter aqui no Databricks

# COMMAND ----------

tabelas_para_ingerir = [
    {"dataset_id": "br_inep_avaliacao_alfabetizacao", "table_id": "uf", "nome_bronze": "uf"},
    {"dataset_id": "br_inep_avaliacao_alfabetizacao", "table_id": "municipio", "nome_bronze": "municipio"},
    {"dataset_id": "br_inep_avaliacao_alfabetizacao", "table_id": "meta_alfabetizacao_brasil", "nome_bronze": "meta_alfabetizacao_brasil"},
    {"dataset_id": "br_inep_avaliacao_alfabetizacao", "table_id": "meta_alfabetizacao_uf", "nome_bronze": "meta_alfabetizacao_uf"},
    {"dataset_id": "br_inep_avaliacao_alfabetizacao", "table_id": "meta_alfabetizacao_municipio", "nome_bronze": "meta_alfabetizacao_municipio"},
    {"dataset_id": "br_inep_avaliacao_alfabetizacao", "table_id": "alunos", "nome_bronze": "alunos"},
    {"dataset_id": "br_bd_diretorios_brasil", "table_id": "uf", "nome_bronze": "diretorio_uf"},
    {"dataset_id": "br_bd_diretorios_brasil", "table_id": "municipio", "nome_bronze": "diretorio_municipio"},
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Download e gravação na camada Bronze
# MAGIC
# MAGIC Para cada tabela: baixa os dados da Base dos Dados, adiciona duas colunas de
# MAGIC controle (`_ingerido_em` e `_tabela_origem`) e grava como tabela Delta.
# MAGIC
# MAGIC As colunas de controle ajudam a saber depois de onde e quando cada linha veio -
# MAGIC útil tanto para auditoria quanto para o monitoramento da pipeline.

# COMMAND ----------

# CREATE SCHEMA só cria o schema dentro de um catálogo que já existe - o
# catálogo (nível acima, no Unity Catalog) precisa ser criado à parte.
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO_BRONZE}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO_BRONZE}.{SCHEMA_BRONZE}")

for tabela in tabelas_para_ingerir:
    print(f"Baixando {tabela['dataset_id']}.{tabela['table_id']}...")

    query = f"SELECT * FROM `{PROJETO_BASE_DOS_DADOS}.{tabela['dataset_id']}.{tabela['table_id']}`"
    df_pandas = cliente_bigquery.query(query).to_dataframe()

    df_spark = (
        spark.createDataFrame(df_pandas)
        .withColumn("_ingerido_em", current_timestamp())
        .withColumn("_tabela_origem", lit(f"{tabela['dataset_id']}.{tabela['table_id']}"))
    )

    nome_completo = f"{CATALOGO_BRONZE}.{SCHEMA_BRONZE}.{tabela['nome_bronze']}"
    df_spark.write.format("delta").mode("overwrite").saveAsTable(nome_completo)

    print(f"OK: {nome_completo} ({df_spark.count()} linhas)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Próximos passos
# MAGIC
# MAGIC Com os dados brutos salvos na camada Bronze, o próximo notebook (camada Silver)
# MAGIC vai limpar, padronizar os nomes de colunas (ex: `sigla_uf` vs `sigla`) e juntar
# MAGIC as tabelas relacionadas.
