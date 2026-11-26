import os
import uuid
from datetime import datetime, timezone
from snowflake.connector import connect
OBJECTS=["account","contact","opportunity","opportunity_line_item"]
def connection():
    return connect(account=os.environ["SNOWFLAKE_ACCOUNT"],user=os.environ["SNOWFLAKE_USER"],password=os.environ["SNOWFLAKE_PASSWORD"],role=os.getenv("SNOWFLAKE_ROLE","SALESFORCE_TRANSFORMER"),warehouse=os.getenv("SNOWFLAKE_WAREHOUSE","SALESFORCE_COMPUTE_SMALL"),database=os.getenv("SNOWFLAKE_DATABASE","SALESFORCE_ANALYTICS_DB"),schema="RAW")
def copy_from_s3():
    stage=os.getenv("SNOWFLAKE_SALESFORCE_STAGE","SALESFORCE_RAW_STAGE")
    batch_id=str(uuid.uuid4()); results={}
    with connection() as con:
        for obj in OBJECTS:
            table=f"{obj.upper()}_CDC"
            sql=f"copy into {table} from @{stage}/object={obj}/ file_format=(type=parquet) match_by_column_name=case_insensitive pattern='.*[.]parquet' on_error=abort_statement"
            cur=con.cursor()
            try:
                cur.execute(sql); rows=cur.fetchall(); results[obj]=rows
                parsed=sum(int(r[2] or 0) for r in rows) if rows else 0
                loaded=sum(int(r[3] or 0) for r in rows) if rows else 0
                cur.execute("insert into LOAD_AUDIT values(%s,%s,current_timestamp(),'LOADED',%s,%s,0,null)",(batch_id,obj,parsed,loaded))
            except Exception as exc:
                cur.execute("insert into LOAD_AUDIT values(%s,%s,current_timestamp(),'LOAD_FAILED',0,0,1,%s)",(batch_id,obj,str(exc)[:1000]));con.commit();raise
        con.commit()
    return results
if __name__=='__main__': print(copy_from_s3())
