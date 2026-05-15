from pyspark.sql import SparkSession
from pyspark.sql.functions import col


spark = (
    SparkSession.builder
    .appName("test-silver")
    .getOrCreate()
)


def test_silver_exists():

    df = spark.read.parquet(
        "data/silver/transactions"
    )

    assert df.count() > 0


def test_amount_positive():

    df = spark.read.parquet(
        "data/silver/transactions"
    )

    invalid = df.filter(
        col("amount") <= 0
    ).count()

    assert invalid == 0


def test_risk_score_range():

    df = spark.read.parquet(
        "data/silver/transactions"
    )

    invalid = df.filter(
        (col("risk_score") < 0)
        |
        (col("risk_score") > 100)
    ).count()

    assert invalid == 0