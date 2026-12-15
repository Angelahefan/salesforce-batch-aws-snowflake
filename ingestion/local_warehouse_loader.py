import os
from pathlib import Path

import duckdb

from .config import get_bucket, get_local_s3_root, get_prefix

OBJECTS = ["account", "contact", "opportunity", "opportunity_line_item"]
def warehouse_path():
    return Path(os.getenv("LOCAL_WAREHOUSE_PATH", str(Path(__file__).resolve().parents[1]/"data"/"warehouse.duckdb")))
def parquet_glob(object_name):
    return get_local_s3_root()/get_bucket()/get_prefix()/f"object={object_name}"/"event_date=*"/"event_hour=*"/"*.parquet"
def load_local_raw():
    path=warehouse_path();path.parent.mkdir(parents=True,exist_ok=True)
    con=duckdb.connect(str(path));con.execute("create schema if not exists raw")
    loaded={}
    try:
        for obj in OBJECTS:
            files=list((get_local_s3_root()/get_bucket()/get_prefix()/f"object={obj}").glob("event_date=*/event_hour=*/*.parquet"))
            if not files: loaded[obj]=0;continue
            glob=parquet_glob(obj).as_posix()
            con.execute(f"create or replace table raw.{obj}_cdc as select * from read_parquet('{glob}', union_by_name=true, hive_partitioning=true)")
            loaded[obj]=con.execute(f"select count(*) from raw.{obj}_cdc").fetchone()[0]
    finally: con.close()
    return loaded
if __name__=='__main__': print(load_local_raw())
