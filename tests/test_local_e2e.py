import os,subprocess,sys
from pathlib import Path
import duckdb

def test_local_pipeline(tmp_path,monkeypatch):
    monkeypatch.setenv('SALESFORCE_SIMULATOR_DB',str(tmp_path/'salesforce.db'))
    monkeypatch.setenv('LOCAL_S3_ROOT',str(tmp_path/'local_s3'))
    monkeypatch.setenv('S3_RAW_BUCKET','test-raw')
    monkeypatch.setenv('LOCAL_WAREHOUSE_PATH',str(tmp_path/'warehouse.duckdb'))
    from salesforce_simulator.generator import init,mutate
    from ingestion.cdc_extract import run
    from ingestion.local_warehouse_loader import load_local_raw
    init();initial=run('2026-11-18');mutate(updates=2,inserts=1,deletes=1);incremental=run('2026-11-19')
    assert sum(x['rows'] for x in initial)==100
    assert sum(x['rows'] for x in incremental)>=4
    loaded=load_local_raw();assert loaded['account']==25;assert loaded['opportunity']>=28
