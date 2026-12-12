import polars as pl

from common import files, date_range, COLUMNS, ZONES


def query(n):
    start, end = date_range(n)

    # Wczytanie danych
    df = pl.concat([
    pl.scan_parquet(p).select(COLUMNS)
    for p in files(n)
])

    # Filtrowanie danych
    df = df.filter(
        (pl.col("fare_amount") > 0) &
        (pl.col("trip_distance") > 0) &
        (pl.col("tpep_pickup_datetime") >= start) &
        (pl.col("tpep_pickup_datetime") < end)
    )

    # Wczytanie tabeli stref
    zones = pl.scan_csv(ZONES).select(
        ["LocationID", "Borough"]
    )

    # Złączenie tabel
    df = df.join(
        zones,
        left_on="PULocationID",
        right_on="LocationID",
        how="inner"
    )

    # Wyznaczenie godziny rozpoczęcia przejazdu
    df = df.with_columns(
        pl.col("tpep_pickup_datetime").dt.hour().alias("hour")
    )

    # Grupowanie i agregacja
    result = (
        df.group_by(["Borough", "hour"])
        .agg(
            pl.len().alias("trips"),
            pl.col("fare_amount").mean().alias("avg_fare")
        )
        .sort(["Borough", "hour"])
        .collect()
    )

    return result.to_pandas()