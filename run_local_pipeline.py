import subprocess,sys
from salesforce_simulator.generator import init,mutate
from ingestion.cdc_extract import run as extract
from ingestion.reconciliation import reconcile
from ingestion.local_warehouse_loader import load_local_raw

def main():
    init();mutate();results=extract();print('CDC',results);print('RECONCILE',reconcile(results));print('RAW',load_local_raw())
    subprocess.run(['dbt','deps','--project-dir','dbt','--profiles-dir','dbt'],check=True)
    subprocess.run(['dbt','build','--project-dir','dbt','--profiles-dir','dbt','--target','local'],check=True)
    print('LOCAL PIPELINE SUCCESS')
if __name__=='__main__':main()
