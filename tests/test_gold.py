from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("test-gold")
    .getOrCreate()
)


def test_avg_risk_exists():

    df = spark.read.parquet(
        "data/gold/avg_risk_by_region"
    )

    assert df.count() > 0


def test_top_recent_sales():

    df = spark.read.parquet(
        "data/gold/top_recent_sales"
    )

    assert df.count() == 3