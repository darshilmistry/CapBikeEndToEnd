import os
import hashlib
import pandas as pd
from sqlalchemy import create_engine, text
from pathlib import Path

V1_COLS = ["Duration", "Start date", "End date", "Start station number", 
            "Start station", "End station number", "End station", 
            "Bike number", "Member type"]

HASH_COLS = [c for c in V1_COLS if c != "Duration"]


def legacy_id(row):
    s = "|".join("" if pd.isna(row[c]) else str(row[c]).strip() for c in HASH_COLS)
    return "X" + hashlib.sha1(s.encode()).hexdigest()[:15].upper()


def make_bronze(ti):

    info = ti.xcom_pull(task_ids="seek_data")
    schema, path = info["schema"], info["path"]

    engine_uri = (
        f"postgresql+psycopg2://{os.environ['WAREHOUSE_USER']}"
        f":{os.environ['WAREHOUSE_PASSWORD']}"
        f"@warehouse:5432/bikeshare"
    )

    try:

        df = pd.read_csv(list(Path(path).glob("*.csv"))[0], dtype=str)

        if schema == "v1":
            df["ride_id"] = df.apply(legacy_id, axis=1)
            df = df.drop(columns=["Duration", "Bike number"])

            df.columns = ["started_at", "ended_at", "start_station_id", "start_station_name", 
                          "end_station_id", "end_station_name", "member_casual", "ride_id"]

            df["rideable_type"] = "unknown"

            for c in ["start_lat", "start_lng", "end_lat", "end_lng"]:
                df[c] = None

            df = df[[
                "ride_id", "rideable_type", "started_at", "ended_at", "start_station_name", "start_station_id",
                "end_station_name", "end_station_id", "start_lat", "start_lng", "end_lat", "end_lng", "member_casual"
            ]]

        elif schema == "v2":
            pass  

        else:
            raise ValueError(f"Unknown schema: {schema}") # TODO REOMVE BEFORE PRODUCTION

        engine = create_engine(engine_uri)

        with engine.begin() as conn:
            conn.execute(text("TRUNCATE bronze.trips"))
        df.to_sql("trips", engine, schema="bronze", if_exists="append", index=False)

    except Exception as E:
        print(f"Exception {E}")
        raise  # TODO REMOVE BEFORE PRODUCTION