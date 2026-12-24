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

def create_clean_policy_table(con):
    con.execute("""
        CREATE OR REPLACE TABLE policy_clean AS
        WITH sev_agg AS (
            SELECT
                CAST(IDpol AS BIGINT) AS IDpol,
                COUNT(*) AS sev_claim_count,
                SUM(ClaimAmount) AS loss_uncapped,
                SUM(LEAST(ClaimAmount, 100000.0)) AS loss_capped_100k,
                MAX(ClaimAmount) AS max_single_claim
            FROM raw_sev
            GROUP BY 1
        )
        SELECT
            CAST(f.IDpol AS BIGINT) AS IDpol,
            CAST(f.ClaimNb AS INTEGER) AS reported_claim_nb,
            LEAST(CAST(f.Exposure AS DOUBLE), 1.0) AS exposure_capped,
            CAST(f.Exposure AS DOUBLE) AS exposure_raw,
            CAST(f.Area AS VARCHAR) AS Area,
            CAST(f.VehPower AS INTEGER) AS VehPower,
            CAST(f.VehAge AS INTEGER) AS VehAge,
            CAST(f.DrivAge AS INTEGER) AS DrivAge,
            CAST(f.BonusMalus AS INTEGER) AS BonusMalus,
            CAST(f.VehBrand AS VARCHAR) AS VehBrand,
            CAST(f.VehGas AS VARCHAR) AS VehGas,
            CAST(f.Density AS DOUBLE) AS Density,
            CAST(f.Region AS VARCHAR) AS Region,
            COALESCE(s.sev_claim_count, 0) AS claim_count,
            COALESCE(s.loss_uncapped, 0.0) AS loss_uncapped,
            COALESCE(s.loss_capped_100k, 0.0) AS loss_capped_100k
        FROM raw_freq f
        LEFT JOIN sev_agg s
            ON CAST(f.IDpol AS BIGINT) = s.IDpol
        WHERE CAST(f.Exposure AS DOUBLE) > 0;
    """)
    con.commit()
    return 0

def ingest_procedure(con):
    create_freq_parquets()
    create_sev_parquets()
    import_to_duckdb(con)
    create_clean_policy_table(con)
    return 0

def main():
    print("ingest.py working correctly")
    return 0

if __name__ == "__main__":
    main()