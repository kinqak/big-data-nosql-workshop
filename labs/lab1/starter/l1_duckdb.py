import duckdb

from common import files, date_range, ZONES


def query(n):
    start, end = date_range(n)

    # Utworzenie połączenia z bazą danych
    con = duckdb.connect()

    # Wykonanie zapytania SQL
    result = con.execute("""
        SELECT
            z.Borough,
            EXTRACT(HOUR FROM t.tpep_pickup_datetime) AS hour,
            COUNT(*) AS trips,
            AVG(t.fare_amount) AS avg_fare

        FROM read_parquet(?) AS t

        INNER JOIN read_csv_auto(?) AS z
            ON t.PULocationID = z.LocationID

        WHERE t.fare_amount > 0
            AND t.trip_distance > 0
            AND t.tpep_pickup_datetime >= ?
            AND t.tpep_pickup_datetime < ?

        GROUP BY z.Borough, hour
        ORDER BY z.Borough, hour
    """, [files(n), str(ZONES), start, end]).df()

    # Zamknięcie połączenia
    con.close()

    return result