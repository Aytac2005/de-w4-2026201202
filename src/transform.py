import json
import logging
from pathlib import Path

import pandas as pd

Path("logs").mkdir(exist_ok=True)
logging.basicConfig(
    filename="logs/pipeline.log",
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    encoding="utf-8",
)
log = logging.getLogger("transform")


def build_silver(day):
    """Bronze JSON-ları oxuyur, tipləri düzəldir, Parquet saxlayır."""
    files = sorted(Path("bronze", day).glob("page_*.json"))
    rows = []
    for f in files:
        rows.extend(json.loads(f.read_text(encoding="utf-8"))["items"])

    df = pd.DataFrame(rows)
    df["ts"] = pd.to_datetime(df["ts"])             # mətn -> tarix/saat
    df["temp_c"] = df["temp_c"].astype("float64")
    df["pm25"] = df["pm25"].astype("float64")
    df["sensor"] = df["sensor"].astype("string")
    df["city"] = df["city"].astype("string")
    df = df.drop_duplicates(subset=["sensor", "ts"])  # təkrar sətir qalmasın

    out = Path("silver") / f"{day}.parquet"
    out.parent.mkdir(exist_ok=True)
    df.to_parquet(out, index=False)
    log.info("day=%s silver_rows=%s files=%s", day, len(df), len(files))
    return df


def build_gold(df, day):
    """Hər sensor üçün: orta temperatur, maks PM2.5, PM2.5>35 olan saatlar."""
    df = df.copy()
    df["day"] = df["ts"].dt.strftime("%Y-%m-%d")
    gold = (
        df.groupby(["sensor", "day"])
        .agg(
            avg_temp_c=("temp_c", "mean"),
            max_pm25=("pm25", "max"),
            hours_pm25_over_35=("pm25", lambda s: int((s > 35).sum())),
        )
        .reset_index()
    )
    gold["avg_temp_c"] = gold["avg_temp_c"].round(2)
    gold["sensor"] = gold["sensor"].astype(str)

    out = Path("gold") / f"{day}.parquet"
    out.parent.mkdir(exist_ok=True)
    gold.to_parquet(out, index=False)
    log.info("day=%s gold_rows=%s", day, len(gold))
    return gold


def transform_day(day):
    return build_gold(build_silver(day), day)


if __name__ == "__main__":
    day = "2026-11-03"
    gold = transform_day(day)
    print(gold)