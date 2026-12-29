import polars as pl
from sklearn.datasets import fetch_openml

IGP = {"policies" : 41214, "claims": 41215}

def create_raw_parquet(data_key):
    mlid = IGP[data_key]
    raw = fetch_openml(data_id=mlid, as_frame=True).frame
    raw["IDpol"] = raw["IDpol"].astype(int)
    raw["ID"] = raw.index
    parquet_path = f"data/raw/{data_key}.parquet"
    raw.to_parquet(parquet_path)
    return 0

def create_freq_parquets():
    data_key = "policies"
    create_raw_parquet(data_key)
    return 0

def create_sev_parquets():
    data_key = "claims"
    create_raw_parquet(data_key)
    return 0


def import_raw_to_duckdb(con):
    con.execute("""
        CREATE OR REPLACE TABLE raw_policies AS
        SELECT * FROM read_parquet('data/raw/policies.parquet');

        CREATE OR REPLACE TABLE raw_claims AS
        SELECT * FROM read_parquet('data/raw/claims.parquet');""")
    con.commit()
    return 0

def create_data_waterfall_table(con):
    con.execute("""CREATE OR REPLACE TABLE waterfall (
                CleaningStep VARCHAR NOT NULL,
                RowsRemovedPolicies INT NOT NULL,
                RowsRemovedClaims INT NOT NULL,
                ExposureRemoved DOUBLE NOT NULL,
                IncurredLossRemoved DOUBLE NOT NULL);"""
    )
    con.commit()
    return 0

def data_waterfall_table(con):

    con.execute("SELECT ID FROM raw_policies;")
    all_policies = set([x[0] for x in con.fetchall()])
    policies_so_far = all_policies
    con.execute("SELECT ID FROM raw_claims;")
    all_claims = set([x[0] for x in con.fetchall()])
    claims_so_far = all_claims

    create_data_waterfall_table(con)

    #Find missing claims and policies
    con.execute("""SELECT ID FROM raw_policies WHERE IDpol IS NULL;""")
    missing_policy_id = set([x[0] for x in con.fetchall()])
    policies_so_far = policies_so_far - missing_policy_id

    con.execute("""SELECT ID FROM raw_claims WHERE IDpol IS NULL OR ClaimAmount IS NULL;""")
    missing_claim_id = set([x[0] for x in con.fetchall()])
    claims_so_far = claims_so_far - missing_claim_id

    rows_removed = len(missing_policy_id)
    con.execute("""SELECT COALESCE(SUM(Exposure),0.0) FROM raw_policies WHERE IDpol IS NULL;""")
    exp_sum = con.fetchone()[0]
    params = ("Drop Missing Policy IDs", rows_removed, 0, exp_sum, 0.0)
    con.execute("""INSERT INTO waterfall VALUES (?,?,?,?,?);""",params)

    rows_removed = len(missing_claim_id)
    con.execute("""SELECT COALESCE(SUM(ClaimAmount), 0.0) FROM raw_claims WHERE IDpol IS NULL OR ClaimAmount IS NULL;""")
    loss_sum = con.fetchone()[0]
    params = ("Drop Missing Claim IDs or Missing Claim Amounts", 0, rows_removed, 0.0, loss_sum)
    con.execute("""INSERT INTO waterfall VALUES (?,?,?,?,?);""",params)

    #Check for orphaned policies
    con.execute("""SELECT ID FROM raw_claims WHERE IDpol NOT IN (SELECT IDpol FROM raw_policies);""")
    orphaned_claims = set([x[0] for x in con.fetchall()])
    orphaned_claims = orphaned_claims - missing_policy_id
    rows_removed = len(orphaned_claims)
    con.execute("""SELECT COALESCE(SUM(ClaimAmount), 0.0) FROM raw_claims WHERE IDpol NOT IN (SELECT IDpol FROM raw_policies);""")
    loss_sum = con.fetchone()[0]
    params = ("Remove Orphaned Policy Claims", 0, rows_removed, 0.0, loss_sum)
    con.execute("""INSERT INTO waterfall VALUES (?,?,?,?,?);""",params)
    claims_so_far = claims_so_far - orphaned_claims

    #Check for policies with exposure zero
    con.execute("""SELECT ID FROM raw_policies WHERE Exposure=0.0;""")
    exposure_0_policies = set([x[0] for x in con.fetchall()])
    exposure_0_policies = exposure_0_policies - missing_policy_id
    rows_removed_policies = len(exposure_0_policies)
    con.execute("""SELECT ID FROM raw_claims WHERE IDpol IN (SELECT IDpol FROM raw_policies WHERE Exposure=0.0);""")
    #remove claims where the policy has exposure 0. I need to check if this is the correct procedure
    exposure_0_claims = set([x[0] for x in con.fetchall()])
    exposure_0_claims = exposure_0_claims - missing_claim_id
    rows_removed_claims = len(exposure_0_claims)
    con.execute("""SELECT COALESCE(SUM(ClaimAmount), 0.0) FROM raw_claims WHERE IDpol IN (SELECT IDpol FROM raw_policies WHERE Exposure=0.0);""")
    loss_sum = con.fetchone()[0]
    params = ("Remove Policies/Claims With Exposure 0", rows_removed_policies, rows_removed_claims, 0.0, loss_sum)
    con.execute("""INSERT INTO waterfall VALUES (?,?,?,?,?);""",params)
    policies_so_far = policies_so_far - exposure_0_policies
    claims_so_far = claims_so_far - exposure_0_claims
    
    df = pl.DataFrame({"ID": list(all_policies - policies_so_far)})
    con.execute("CREATE OR REPLACE TABLE PoliciesToRemove (ID INT NOT NULL);")
    con.execute("INSERT INTO PoliciesToRemove SELECT * FROM df;")
    
    df = pl.DataFrame({"ID": list(all_claims - claims_so_far)})
    con.execute("CREATE OR REPLACE TABLE ClaimsToRemove (ID INT NOT NULL);")
    con.execute("INSERT INTO ClaimsToRemove SELECT * FROM df;")

    con.commit()
    
    return 0

def clean_tables(con):
    con.execute("""SELECT ID FROM ClaimsToRemove;""")
    dog = [x[0] for x in con.fetchall()]
    claims_df = pl.DataFrame({"ID": dog})
    con.execute("""SELECT ID FROM PoliciesToRemove;""")
    dog = [x[0] for x in con.fetchall()]
    policies_df = pl.DataFrame({"ID": dog})
    
    con.execute("""
    CREATE TABLE claims AS
    SELECT raw_claims.* 
    FROM raw_claims
    WHERE raw_claims.ID NOT IN (SELECT claims_df.ID FROM claims_df);
    """)

    con.execute("""
    CREATE TABLE policies AS
    SELECT raw_policies.*
    FROM raw_policies
    WHERE raw_policies.ID NOT IN (SELECT policies_df.ID FROM policies_df);
    """)

    con.commit()


def create_agg_policy_raw_table(con):
    con.execute("""
        CREATE OR REPLACE TABLE agg_policy_raw AS
        WITH sev_agg AS (
            SELECT
                CAST(IDpol AS BIGINT) AS IDpol,
                COUNT(*) AS sev_claim_count,
                SUM(ClaimAmount) AS loss_uncapped,
                SUM(LEAST(ClaimAmount, 100000.0)) AS loss_capped_100k,
                MAX(ClaimAmount) AS max_single_claim
            FROM raw_claims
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
        FROM raw_policies f
        LEFT JOIN sev_agg s
        ON    f.IDpol = s.IDpol;
    """)
    con.commit()
    return 0

def ingest_procedure(con):
    create_freq_parquets()
    create_sev_parquets()
    import_raw_to_duckdb(con)
    #create_agg_policy_raw_table(con)
    data_waterfall_table(con)
    clean_tables(con)
    
    return 0

def main():
    print("ingest.py working correctly")
    return 0

if __name__ == "__main__":
    main()