
# TODO QA

import requests
import zipfile
import pandas
from pathlib import Path
import csv
from io import BytesIO

def make_raw(year, month):

    if len(month) == 1:
        month = "0" + month

    request_url = f'https://s3.amazonaws.com/capitalbikeshare-data/{year}{month}-capitalbikeshare-tripdata.zip'
    raw_path = f'/opt/airflow/dbt/Data/Raw/{year}/{month}'

    SCHEMAS = {
        "v1": [ "Duration", "Start date", "End date", "Start station number", 
                "Start station", "End station number", "End station", 
                "Bike number", "Member type" ],
        "v2": [ "ride_id", "rideable_type", "started_at", "ended_at", 
                "start_station_name", "start_station_id", "end_station_name", 
                "end_station_id", "start_lat", "start_lng", "end_lat", "end_lng", "member_casual"],
    }

    try:
        response = requests.get(request_url, allow_redirects = True)
        zip = zipfile.ZipFile(BytesIO(response.content))
        zip.extractall(raw_path) 

        file = list(Path(raw_path).glob("*.csv"))[0]

        with open(file, newline="", encoding="utf-8-sig") as f:
            header = [c.strip() for c in next(csv.reader(f))]
        
        for label, cols in SCHEMAS.items():
            if header == cols:
                
                return {"schema": label, "path":raw_path}
 
        raise ValueError(f"Unknown schema in {file}: {header}")

    except Exception as E:
        print(f"Exception{E}")
        raise # TODO REMOVE BEFORE PRODUCTION