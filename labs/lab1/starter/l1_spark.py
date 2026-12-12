from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import files, date_range, COLUMNS, ZONES


def prepare():
    global spark

    # Uruchomienie sesji Sparka
    spark = (
        SparkSession.builder
        .appName("Laboratorium 1")
        .master("local[*]")
        .getOrCreate()
    )


def query(n):
    start, end = date_range(n)

    # Wczytanie danych
    df = spark.read.parquet(*files(n)).select(*COLUMNS)

    # Filtrowanie danych
    df = df.filter(
        (F.col("fare_amount") > 0) &
        (F.col("trip_distance") > 0) &
        (F.col("tpep_pickup_datetime") >= start) &
        (F.col("tpep_pickup_datetime") < end)
    )

    # Wczytanie tabeli stref
    zones = (
        spark.read.csv(
            str(ZONES),
            header=True,
            inferSchema=True
        )
        .select("LocationID", "Borough")
    )

    # Złączenie tabel
    df = df.join(
        zones,
        df["PULocationID"] == zones["LocationID"],
        how="inner"
    )

    # Wyznaczenie godziny rozpoczęcia przejazdu
    df = df.withColumn(
        "hour",
        F.hour("tpep_pickup_datetime")
    )

    # Grupowanie i agregacja
    result = (
        df.groupBy("Borough", "hour")
        .agg(
            F.count("*").alias("trips"),
            F.avg("fare_amount").alias("avg_fare")
        )
        .orderBy("Borough", "hour")
    )

    return result.toPandas()