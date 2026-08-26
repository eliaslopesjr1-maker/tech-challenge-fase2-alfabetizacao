"""Validações de qualidade de dados.

Funções reutilizadas pelos notebooks de Silver e Gold para checar duplicidade,
valores ausentes e consistência entre tabelas (chaves de relacionamento).

Cada checagem devolve um dicionário (`ok`, `detalhe`, ...) em vez de lançar uma
exceção na hora - assim o notebook que chamou decide se quer só avisar ou parar a
execução, e todos os resultados podem ser gravados juntos em uma tabela de
histórico (`registrar_relatorio`), que serve de base para o monitoramento da
pipeline (quantas checagens passaram/falharam a cada execução).

Este arquivo é um módulo Python comum (sem formatação de notebook Databricks)
de propósito: precisa ser importável como `quality.validacoes` pelos notebooks
de Silver e Gold, e um arquivo com o cabeçalho "# Databricks notebook source"
é tratado pelo Databricks como notebook, não como módulo importável.
"""

from pyspark.sql import functions as F


def checar_duplicidade(df, colunas_chave, nome_tabela):
    """Compara o total de linhas com o total de combinações distintas de
    `colunas_chave` - qualquer diferença indica linha duplicada."""
    total = df.count()
    distintos = df.dropDuplicates(colunas_chave).count()
    duplicados = total - distintos

    return {
        "checagem": "duplicidade",
        "tabela": nome_tabela,
        "ok": duplicados == 0,
        "detalhe": f"{duplicados} linha(s) duplicada(s) considerando a chave {colunas_chave}",
    }


def checar_valores_ausentes(df, colunas_obrigatorias, nome_tabela):
    """Conta valores nulos em cada coluna que não deveria ficar vazia.
    Retorna uma lista com uma checagem por coluna."""
    resultados = []
    for coluna in colunas_obrigatorias:
        ausentes = df.filter(F.col(coluna).isNull()).count()
        resultados.append({
            "checagem": "valores_ausentes",
            "tabela": nome_tabela,
            "ok": ausentes == 0,
            "detalhe": f"{ausentes} valor(es) ausente(s) na coluna '{coluna}'",
        })
    return resultados


def checar_chave_estrangeira(df_fato, df_dimensao, coluna_chave, nome_tabela):
    """Verifica se todo valor de `coluna_chave` em `df_fato` existe em
    `df_dimensao` (ex: todo id_municipio em alunos existe na tabela município)."""
    orfaos = (
        df_fato
        .join(df_dimensao.select(coluna_chave).distinct(), on=coluna_chave, how="left_anti")
        .count()
    )

    return {
        "checagem": "chave_estrangeira",
        "tabela": nome_tabela,
        "ok": orfaos == 0,
        "detalhe": f"{orfaos} registro(s) com '{coluna_chave}' sem correspondência em {nome_tabela}",
    }


def registrar_relatorio(spark, resultados, camada, catalogo="quality", schema="alfabetizacao"):
    """Grava os resultados das checagens (uma lista de dicionários) como uma
    tabela Delta e imprime um resumo. Essa tabela é o histórico usado para
    monitorar a pipeline: dá para consultar depois quantas checagens falharam,
    em qual tabela e em qual execução.
    """
    # CREATE SCHEMA só cria o schema dentro de um catálogo que já existe - o
    # catálogo (nível acima, no Unity Catalog) precisa ser criado à parte.
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{schema}")

    linhas = [{**resultado, "camada": camada} for resultado in resultados]
    df_relatorio = (
        spark.createDataFrame(linhas)
        .withColumn("executado_em", F.current_timestamp())
    )
    df_relatorio.write.format("delta").mode("append").saveAsTable(
        f"{catalogo}.{schema}.relatorio_qualidade"
    )

    falhas = [resultado for resultado in resultados if not resultado["ok"]]
    if falhas:
        print(f"ALERTA: {len(falhas)}/{len(resultados)} checagem(ns) de qualidade falharam na camada '{camada}':")
        for falha in falhas:
            print(f"  - [{falha['tabela']}] {falha['checagem']}: {falha['detalhe']}")
    else:
        print(f"OK: todas as {len(resultados)} checagem(ns) de qualidade da camada '{camada}' passaram.")

    return df_relatorio
