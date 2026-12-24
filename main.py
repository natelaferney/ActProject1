import duckdb
import polars as pl
from pathlib import Path
from actproject1.ingest import ingest_procedure as ingest

#Config Settings
################

#Database
DB = ("data/duck1.duckdb", {"storage_compatibility_version": "v1.5.0"})

#Ingest Procedure. Changeto 0 zero to no run ingest procedure.
#You may choose to do this if you've already created the database
INGEST = 1

##################

def cleanup():
    folder = Path("./data")

    for file_path in folder.glob("*.parquet"):
        file_path.unlink(missing_ok=True)
    
    for file_path in folder.glob("*.duckdb"):
        file_path.unlink(missing_ok=True)
    
    return 0

def folder_setup():
    Path("data/raw").mkdir(parents=True, exist_ok=True)
    Path("data/processed").mkdir(parents=True, exist_ok=True)
    return 0

def main():
    folder_setup()
    con = duckdb.connect(DB[0], config=DB[1])
    if INGEST:
        cleanup()
        ingest(con)
    con.close()
        

if __name__ == "__main__":
    main()
    print("FINISHED EXECUTION")
