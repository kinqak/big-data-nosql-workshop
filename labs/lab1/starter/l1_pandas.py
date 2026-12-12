import pandas as pd

from common import files, date_range, COLUMNS, ZONES


def query(n):
    start, end = date_range(n)

    # Wczytanie danych
    df = pd.concat(
        [pd.read_parquet(p, columns=COLUMNS) for p in files(n)],
        ignore_index=True
    )

    # Filtrowanie danych
    df = df[
        (df["fare_amount"] > 0) &
        (df["trip_distance"] > 0) &
        (df["tpep_pickup_datetime"] >= start) &
        (df["tpep_pickup_datetime"] < end)
    ].copy()

    # Wczytanie tabeli stref
    zones = pd.read_csv(
    ZONES,
    usecols=["LocationID", "Borough"],
    keep_default_na=False
)

    # Złączenie tabel
    df = df.merge(
        zones,
        left_on="PULocationID",
        right_on="LocationID",
        how="inner"
    )

    # Wyznaczenie godziny rozpoczęcia przejazdu
    df["hour"] = df["tpep_pickup_datetime"].dt.hour

    # Grupowanie i agregacja
    result = (
        df.groupby(["Borough", "hour"], dropna=False)
        .agg(
            trips=("fare_amount", "size"),
            avg_fare=("fare_amount", "mean")
        )
        .reset_index()
        .sort_values(["Borough", "hour"])
        .reset_index(drop=True)
    )

    return result