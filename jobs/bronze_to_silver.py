from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import logging


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

logger = logging.getLogger(__name__)


# SPARK SESSION

spark = (
    SparkSession.builder
    .appName("bronze-to-silver")

    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.driver.memory", "2g")
    .config("spark.executor.memory", "2g")

    .getOrCreate()
)

logger.info("Sessão Spark iniciada")


# READ BRONZE

logger.info("Lendo camada bronze")

df = spark.read.parquet(
    "data/bronze/transactions"
)

logger.info(f"Linhas lidas da camada bronze: {df.count()}")


# REMOVE DUPLICATES

logger.info("Removendo duplicatas")

df = df.dropDuplicates()

logger.info(f"Linhas após deduplicação: {df.count()}")


# VALIDATION RULES


VALID_TRANSACTION_TYPES = [
    "purchase",
    "sale",
    "transfer"
]

VALID_ANOMALIES = [
    "low_risk",
    "moderate_risk",
    "high_risk"
]



# VALID RECORDS

logger.info("Filtrando registros válidos para camada silver")

valid_df = (
    df


    .filter(
        col("transaction_type").isin(
            VALID_TRANSACTION_TYPES
        )
    )

    # anomaly validation
    .filter(
        col("anomaly").isin(
            VALID_ANOMALIES
        )
    )

    # positive amount
    .filter(
        col("amount") > 0
    )

    # valid risk score
    .filter(
        (col("risk_score") >= 0) &
        (col("risk_score") <= 100)
    )

    # valid session duration
    .filter(
        col("session_duration") > 0
    )

    .filter(
        col("receiving_address").isNotNull()
    )

    .filter(
        col("sending_address").isNotNull()
    )
)

logger.info(f"Registros válidos: {valid_df.count()}")



# QUARANTINE RECORDS


logger.info("Generating quarantine records")

quarantine_df = df.subtract(valid_df)

logger.info(f"Registros em quarentena: {quarantine_df.count()}")



# WRITE SILVER

logger.info("Escrevendo camada silver")

(
    valid_df.write
    .mode("overwrite")
    .partitionBy("transaction_type")
    .parquet("data/silver/transactions")
)

logger.info("Camada silver escrita com sucesso")



# WRITE QUARANTINE

logger.info("Escrevendo camada de quarentena")

(
    quarantine_df.write
    .mode("overwrite")
    .parquet("data/silver/quarantine")
)

logger.info("Camada de quarentena escrita com sucesso")


# QUALITY METRICS

total_records = df.count()
valid_records = valid_df.count()
invalid_records = quarantine_df.count()

quality_rate = round(
    (valid_records / total_records) * 100,
    2
)

logger.info("========== METRICAS DE QUALIDADE ==========")
logger.info(f"Total de registros: {total_records}")
logger.info(f"Registros válidos: {valid_records}")
logger.info(f"Registros inválidos: {invalid_records}")
logger.info(f"Taxa de qualidade: {quality_rate}%")
logger.info("=====================================")



# SAMPLE DATA
logger.info("Mostrando amostra dos dados válidos")

valid_df.show(5, truncate=False)

logger.info("Mostrando amostra dos dados em quarentena")

quarantine_df.show(5, truncate=False)


# STOP SESSION


spark.stop()

logger.info("Sessão Spark Finalizada")