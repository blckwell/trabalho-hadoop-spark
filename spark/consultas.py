#!/usr/bin/env python3
"""Consultas analíticas distribuídas sobre logs HTTP usando PySpark DataFrames."""
import argparse
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType


SCHEMA_LOGS = StructType([
    StructField("timestamp", StringType(), True),
    StructField("ip", StringType(), True),
    StructField("recurso", StringType(), True),
    StructField("status", IntegerType(), True),
    StructField("bytes", LongType(), True),
])


def salvar_csv_sem_cabecalho(df, caminho_saida):
    """Grava o DataFrame no HDFS como texto 'chave,valor' compatível com resultados_esperados.txt."""
    colunas = [F.col(c).cast("string") for c in df.columns]
    df.select(F.concat_ws(",", *colunas).alias("linha")) \
      .write.mode("overwrite").text(caminho_saida)


def executar_q1(df, dir_saida):
    total = df.count()
    spark = df.sparkSession
    df_res = spark.createDataFrame([(total,)], ["total"])
    salvar_csv_sem_cabecalho(df_res, f"{dir_saida}/q1")


def executar_q2(df, dir_saida):
    df_res = (
        df.groupBy("ip")
        .agg(F.count("*").alias("acessos"))
        .orderBy(F.col("ip").asc())
    )
    salvar_csv_sem_cabecalho(df_res, f"{dir_saida}/q2")


def executar_q3(df, dir_saida):
    df_res = (
        df.groupBy("status")
        .agg(F.count("*").alias("acessos"))
        .orderBy(F.col("status").asc())
    )
    salvar_csv_sem_cabecalho(df_res, f"{dir_saida}/q3")


def executar_q4(df, dir_saida):
    df_res = (
        df.groupBy("recurso")
        .agg(F.sum("bytes").alias("total_bytes"))
        .orderBy(F.col("recurso").asc())
    )
    salvar_csv_sem_cabecalho(df_res, f"{dir_saida}/q4")


def executar_q5(df, dir_saida):
    df_res = (
        df.groupBy("recurso")
        .agg(F.count("*").alias("acessos"))
        .orderBy(F.col("acessos").desc(), F.col("recurso").asc())
        .limit(10)
    )
    salvar_csv_sem_cabecalho(df_res, f"{dir_saida}/q5")


def main():
    parser = argparse.ArgumentParser(description="Consultas distribuídas com PySpark")
    parser.add_argument("--entrada", required=True, help="Caminho do CSV no HDFS")
    parser.add_argument("--saida", required=True, help="Diretório base de saída no HDFS")
    parser.add_argument(
        "--consulta",
        default="todas",
        choices=["todas", "Q1", "Q2", "Q3", "Q4", "Q5"],
        help="Consulta a executar (padrão: todas)",
    )
    args = parser.parse_args()

    inicio_total = time.perf_counter()

    spark = (
        SparkSession.builder
        .appName(f"AnaliseLogs-{args.consulta}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    df = (
        spark.read
        .option("header", "true")
        .schema(SCHEMA_LOGS)
        .csv(args.entrada)
    )

    consultas = {
        "Q1": executar_q1,
        "Q2": executar_q2,
        "Q3": executar_q3,
        "Q4": executar_q4,
        "Q5": executar_q5,
    }

    if args.consulta == "todas":
        # Cacheia o DataFrame apenas quando múltiplas consultas reutilizam a mesma leitura
        df.cache()
        for funcao in consultas.values():
            funcao(df, args.saida)
        df.unpersist()
    else:
        consultas[args.consulta](df, args.saida)

    spark.stop()
    fim_total = time.perf_counter()
    print(f"Tempo total (sessao + HDFS I/O + execucao) [{args.consulta}]: {fim_total - inicio_total:.4f} s")


if __name__ == "__main__":
    main()