
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    LongType
)

from pyspark.sql.functions import (
    current_timestamp,
    input_file_name,
    from_unixtime,
    col,
    current_date
)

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
    .appName("bronze-ingestion")
    
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.driver.memory", "2g")
    .config("spark.executor.memory", "2g")

    .getOrCreate()
)

logger.info("Sessão Spark Iniciada")


# SCHEMA
schema = StructType([
    StructField("timestamp", LongType(), True),
    StructField("sending_address", StringType(), True),
    StructField("receiving_address", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("location_region", StringType(), True),
    StructField("ip_prefix", StringType(), True),
    StructField("login_frequency", IntegerType(), True),
    StructField("session_duration", IntegerType(), True),
    StructField("purchase_pattern", StringType(), True),
    StructField("age_group", StringType(), True),
    StructField("risk_score", DoubleType(), True),
    StructField("anomaly", StringType(), True)
])



# READ CSV

logger.info("Lendo arquivo CSV com esquema definido")

df = (
    spark.read
    .option("header", True)
    .schema(schema)
    .csv("data/raw/df_fraud_credit.csv")
)

logger.info(f"Linhas carregadas: {df.count()}")

# BRONZE TRANSFORMATIONS

logger.info("Aplicando transformações para camada bronze")

df_bronze = (
    df

    # UNIX timestamp -> timestamp
    .withColumn(
        "transaction_timestamp",
        from_unixtime(col("timestamp"))
    )

    # ingestion metadata
    .withColumn(
        "ingestion_timestamp",
        current_timestamp()
    )

    .withColumn(
        "source_file",
        input_file_name()
    )

    .withColumn(
        "processing_date",
        current_date()
    )
)


# WRITE BRONZE
logger.info("Escrevendo camada bronze no formato Parquet, particionada por transaction_type")

(
    df_bronze.write
    .mode("overwrite")
    .partitionBy("transaction_type")
    .parquet("data/bronze/transactions")
)

logger.info("Camada bronze escrita com sucesso")

# PREVIEW
logger.info("Mostrando amostra dos dados bronze")

df_bronze.show(5, truncate=False)



# STOP SESSION
spark.stop()

logger.info("Sessão Spark Finalizada")