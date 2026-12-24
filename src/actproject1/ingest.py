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

def create_freq_parquets():
    data_key = "freq"
    mlid = IGP[data_key]
    create_raw_parquet(data_key)
    freq_raw = pl.read_parquet(f"data/raw/{data_key}_{mlid}.parquet")
    #change the ID in freq_raw to int
    freq_raw = freq_raw.cast({"IDpol" : pl.Int64})
    #Create our own ID column indexed starting at 1
    freq_raw = freq_raw.with_columns(
        pl.int_range(1, pl.len() + 1).alias("ID")
    )
    freq_raw.write_parquet(f"data/processed/{data_key}.parquet")
    return 0

def create_sev_parquets():
    data_key = "sev"
    mlid = IGP[data_key]
    create_raw_parquet(data_key)
    sev_raw = pl.read_parquet(f"data/raw/{data_key}_{mlid}.parquet")
    #Create our own ID column indexed starting at 1
    sev_raw = sev_raw.with_columns(
        pl.int_range(1, pl.len() + 1).alias("ID")
    )
    sev_raw.write_parquet(f"data/processed/{data_key}.parquet")
    return 0

def import_to_duckdb(con):
    con.execute("""
        CREATE OR REPLACE TABLE raw_freq AS
        SELECT * FROM read_parquet('data/processed/freq.parquet');

        CREATE OR REPLACE TABLE raw_sev AS
        SELECT * FROM read_parquet('data/processed/sev.parquet');""")
    con.commit()
    return 0

def ingest_procedure(con):
    create_freq_parquets()
    create_sev_parquets()
    import_to_duckdb(con)
    return 0

def main():
    print("ingest.py working correctly")
    return 0

if __name__ == "__main__":
    main()