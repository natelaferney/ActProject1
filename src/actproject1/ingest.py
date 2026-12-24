import duckdb
import polars as pl
from sklearn.datasets import fetch_openml

IGP = {"freq" : 41214, "sev": 41215}

def create_raw_parquet(data_key):
    mlid = IGP[data_key]
    raw = fetch_openml(data_id=mlid, as_frame=True).frame
    parquet_path = f"data/raw/{data_key}_{mlid}.parquet"
    if isinstance(raw, pl.DataFrame):
        raw.write_parquet(parquet_path)
    else:
        pl.from_pandas(raw).write_parquet(parquet_path)
    return 0

def ingest_procedure(con):
    data_key = "freq"
    create_raw_parquet(data_key)

    data_key = "sev"
    create_raw_parquet(data_key)

def main():
    return 0

if __name__ == "__main__":
    main()