from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    desc,
    row_number
)

from pyspark.sql.window import Window

import logging


# LOGGING

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

logger = logging.getLogger(__name__)


# SPARK SESSION

spark = (
    SparkSession.builder
    .appName("silver-to-gold")

    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.driver.memory", "2g")
    .config("spark.executor.memory", "2g")

    .getOrCreate()
)

logger.info("Sessão Spark iniciada")


# READ SILVER

logger.info("Lendo camada silver")

df = spark.read.parquet(
    "data/silver/transactions"
)

logger.info(f"Linhas carregadas da camada silver: {df.count()}")



# Tabela Gold 1

logger.info("Criando tabela gold: avg_risk_by_region")

avg_risk_by_region = (
    df
    .groupBy("location_region")
    .agg(
        avg("risk_score").alias("avg_risk_score")
    )
    .orderBy(
        desc("avg_risk_score")
    )
)

logger.info("Escrevendo tabela gold: avg_risk_by_region")

(
    avg_risk_by_region.write
    .mode("overwrite")
    .parquet("data/gold/avg_risk_by_region")
)

avg_risk_by_region.show(truncate=False)


# Tabela Gold 2
# Última transação de venda por carteira
# Os 3 maiores valores


logger.info("Criando tabela gold: top_recent_sales")

sales_df = (
    df
    .filter(
        col("transaction_type") == "sale"
    )
)

window_spec = (
    Window
    .partitionBy("receiving_address")
    .orderBy(desc("transaction_timestamp"))
)

latest_sales = (
    sales_df
    .withColumn(
        "row_number",
        row_number().over(window_spec)
    )
    .filter(
        col("row_number") == 1
    )
)

top_recent_sales = (
    latest_sales
    .orderBy(desc("amount"))
    .select(
        "receiving_address",
        "amount",
        "transaction_timestamp"
    )
    .limit(3)
)

logger.info("Escrevendo tabela gold: top_recent_sales")

(
    top_recent_sales.write
    .mode("overwrite")
    .parquet("data/gold/top_recent_sales")
)

top_recent_sales.show(truncate=False)


# STOP SESSION

spark.stop()

logger.info("Sessão Spark encerrada")