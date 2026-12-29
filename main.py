import duckdb
import polars as pl
from pathlib import Path
from actproject1.ingest import ingest_procedure as ingest

#Config Settings
################

#Database
DB = ("./data/data.duckdb", {"storage_compatibility_version": "v1.5.0"})

#Ingest Procedure. Changeto 0 zero to no run ingest procedure.
#You may choose to do this if you've already created the database
INGEST = 1

##################

PARAMS = {}
PARAMS["maxExposure"] = 10**5
PARAMS["maxClaims"] = 4

####################

def cleanup():
    folder = Path("./data")
    patterns = ("raw/*.parquet", "processed/*.parquet", "*.duckdb", "*.duckdb.wal")
    for pattern in patterns:
        for file_path in folder.glob(pattern):
            file_path.unlink(missing_ok=True)
    
    return 0

def folder_setup():
    Path("data/raw").mkdir(parents=True, exist_ok=True)
    Path("data/processed").mkdir(parents=True, exist_ok=True)
    return 0

def main():
    folder_setup()
    if INGEST:
        cleanup()
    with duckdb.connect(DB[0], config=DB[1]) as con:
        if INGEST:
            print("INITIALIZING INGEST PROCEDURE\n")
            ingest(con)
        
        

if __name__ == "__main__":
    main()
    print("FINISHED EXECUTION")
