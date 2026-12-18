import logging
from pathlib import Path

import duckdb
import pandas as pd

DB_PATH = "warehouse.duckdb"

Path("logs").mkdir(exist_ok=True)
logging.basicConfig(
    filename="logs/pipeline.log",
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    encoding="utf-8",
)
log = logging.getLogger("load")


def load_day(day):
    """Gold parquet-i bazaya upsert edir."""
    df = pd.read_parquet(Path("gold") / f"{day}.parquet")

    con = duckdb.connect(DB_PATH)
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS gold_readings (
            sensor VARCHAR,
            day DATE,
            avg_temp_c DOUBLE,
            max_pm25 DOUBLE,
            hours_pm25_over_35 INTEGER,
            PRIMARY KEY (sensor, day)
        )
        """
    )
    con.register("g", df)
    con.execute(
        """
        INSERT INTO gold_readings
        SELECT sensor, CAST(day AS DATE), avg_temp_c, max_pm25,
               CAST(hours_pm25_over_35 AS INTEGER)
        FROM g
        ON CONFLICT (sensor, day) DO UPDATE SET
            avg_temp_c = excluded.avg_temp_c,
            max_pm25 = excluded.max_pm25,
            hours_pm25_over_35 = excluded.hours_pm25_over_35
        """
    )
    count = con.execute("SELECT COUNT(*) FROM gold_readings").fetchone()[0]
    con.close()
    log.info("day=%s loaded_rows=%s table_count=%s", day, len(df), count)
    return count


if __name__ == "__main__":
    print("COUNT(*) =", load_day("2026-11-03"))