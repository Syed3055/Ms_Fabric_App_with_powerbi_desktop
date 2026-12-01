# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "ffbc9cef-3f8b-4067-8745-41fe4567b376",
# META       "default_lakehouse_name": "Insurance_DB_LH",
# META       "default_lakehouse_workspace_id": "f4a6d93d-29a6-4308-af49-393e673dabb5",
# META       "known_lakehouses": [
# META         {
# META           "id": "ffbc9cef-3f8b-4067-8745-41fe4567b376"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql.functions import *
from pyspark.sql.types import  *
import notebookutils.notebook
import uuid


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

run_id = str(uuid.uuid4)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE TABLE IF NOT EXISTS control.watermark(
    table_name String, 
    last_watermark_value TIMESTAMP,
    updated_at TIMESTAMP
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE TABLE IF NOT EXISTS control.audit_log(
    run_id String,
    table_name String,
    load_type String,
    source_count BIGINT,
    status String,
    load_time TIMESTAMP
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE TABLE IF NOT EXISTS control.error_log(
    run_id String,
    table_name String,
    error_message String,
    error_type String,
    error_time TIMESTAMP
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE TABLE IF NOT EXISTS control.notification_log(
    run_id String,
    table_name String,
    notification_type String,
    notification_status String,
    notification_time TIMESTAMP
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE TABLE IF NOT EXISTS control.pipeline_log(
    run_id String,
    pipeline_name String,
    start_time String,
    end_time String,
    status String
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE TABLE IF NOT EXISTS control.dq_log(
    run_id String,
    table_name string,
    source_count BIGINT,
    valid_rows BIGINT,
    invalid_rows BIGINT,
    dq_score DECIMAL(12,2),
    invalid_score DECIMAL(12,2),
    status String,
    dq_time TIMESTAMP
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
MERGE INTO control.watermark as t
using (
    select 'adjust' as table_name, '1900-01-01 00:00:00' as last_watermark_value, CURRENT_TIMESTAMP() updated_at
    union all 
    select 'agent' , '1900-01-01 00:00:00', CURRENT_TIMESTAMP()
    union all 
    select 'branch' , '1900-01-01 00:00:00', CURRENT_TIMESTAMP()
    union all 
    select 'claim' , '1900-01-01 00:00:00', CURRENT_TIMESTAMP()
    union all 
    select 'c_payment' , '1900-01-01 00:00:00', CURRENT_TIMESTAMP()
    union all 
    select 'commission' , '1900-01-01 00:00:00', CURRENT_TIMESTAMP()
    union all 
    select 'customer' , '1900-01-01 00:00:00', CURRENT_TIMESTAMP()
    union all 
    select 'customer_feed' , '1900-01-01 00:00:00', CURRENT_TIMESTAMP()
    union all 
    select 'lead' , '1900-01-01 00:00:00', CURRENT_TIMESTAMP()
    union all 
    select 'policy' , '1900-01-01 00:00:00', CURRENT_TIMESTAMP()
    union all 
    select 'policy_endo' , '1900-01-01 00:00:00', CURRENT_TIMESTAMP()
    union all 
    select 'premium_p' , '1900-01-01 00:00:00', CURRENT_TIMESTAMP()
    union all 
    select 'product' , '1900-01-01 00:00:00', CURRENT_TIMESTAMP()
    union all 
    select 'product_c' , '1900-01-01 00:00:00', CURRENT_TIMESTAMP()
    union all 
    select 'service' , '1900-01-01 00:00:00', CURRENT_TIMESTAMP() ) as s
    on t.table_name = s.table_name
    when  not matched THEN
    insert (table_name, last_watermark_value, updated_at) values(
        s.table_name, s.last_watermark_value, s.updated_at
    )
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_adjuster = spark.read.table("Insurance_DB_LH.Bronze.Adjuster")
df_agent = spark.read.table("Insurance_DB_LH.Bronze.Agent")
df_branch = spark.read.table("Insurance_DB_LH.Bronze.Branch")
df_claim = spark.read.table("Insurance_DB_LH.Bronze.Claim")
df_c_payment = spark.read.table("Insurance_DB_LH.Bronze.ClaimPayment")
df_commission =spark.read.table("Insurance_DB_LH.Bronze.Commission")
df_customer = spark.read.table("Insurance_DB_LH.Bronze.Customer")
df_customer_feed = spark.read.table("Insurance_DB_LH.Bronze.CustomerFeedback")
df_lead = spark.read.table("Insurance_DB_LH.Bronze.Lead")
df_policy = spark.read.table("Insurance_DB_LH.Bronze.Policy")
df_policy_endo = spark.read.table("Insurance_DB_LH.Bronze.PolicyEndorsement")
df_premium_p = spark.read.table("Insurance_DB_LH.Bronze.PremiumPayment")
df_product = spark.read.table("Insurance_DB_LH.Bronze.Product")
df_product_c = spark.read.table("Insurance_DB_LH.Bronze.ProductCategory")
df_service = spark.read.table("Insurance_DB_LH.Bronze.ServiceProvider")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dq_rules = {
    "adjust":(col('AdjusterID').isNotNull()
                &col('BranchID').isNotNull()),
    "agent": (col('AgentID').isNotNull()
                &col('Email').isNotNull()),
    "branch": (col('BranchID').isNotNull()
                &col('BranchName').isNotNull()),

    "claim":  (col('ClaimID').isNotNull()
                &col('PolicyID').isNotNull())
                &(col('ClaimAmount')>0),
    "c_payment" : (col('ClaimPaymentID').isNotNull()
                    &col('ClaimID').isNotNull()
                    &(col('Amount')>0)),
    "commission": (col('CommissionID').isNotNull()
                    &col('PolicyID').isNotNull()
                    &col('AgentID').isNotNull()),
    "customer" : (col('CustomerID').isNotNull()
                    &col('BranchID').isNotNull()),
    "customer_feed" : (col('FeedbackID').isNotNull()
                        &col('CustomerID').isNotNull()
                        &col('PolicyID').isNotNull()),
    "lead":       (col('LeadID').isNotNull()
                    &col('ProductID').isNotNull()),
    "policy"    : (col('PolicyID').isNotNull()
                    &col('PolicyNumber').isNotNull()),
    "policy_endo" : (col('EndorsementID').isNotNull()
                    &col('PolicyID').isNotNull()),
    "premium_p" : (col('PaymentID').isNotNull()
                    &col('InstallmentNo').isNotNull()),
    "product" : (col('ProductCode').isNotNull()
                    &col('CategoryID').isNotNull()),
    "product_c" : (col('CategoryID').isNotNull()
                    &col('CategoryCode').isNotNull()),
    "service":   (col('ProviderID').isNotNull() 
                    &col('ProviderName').isNotNull())

                
    
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

table_config = [
    {
        "table_name":"adjust",
        "df":df_adjuster,
        "save":"Tables/silver/dim_adjester",
        "inc_col":"ModifiedDate"
    },
    {
        "table_name":"agent",
        "df":df_agent,
        "save":"Tables/silver/dim_agent",
        "inc_col":"ModifiedDate"
    },
    {
        "table_name":"branch",
        "df": df_branch,
        "save":"Tables/silver/dim_branch",
        "inc_col":"ModifiedDate"
    },
    {
        "table_name":"claim",
        "df":df_claim,
        "save":"Tables/silver/fct_claim",
        "inc_col":"ModifiedDate"
    },
    {
        "table_name":"c_payment",
        "df":df_c_payment,
        "save":"Tables/silver/fct_claim_payment",
        "inc_col":"ModifiedDate"
    },
    {
        "table_name":"commission",
        "df":df_commission,
        "save":"Tables/silver/dim_commission",
        "inc_col":"ModifiedDate"
    },
    {
        "table_name":"customer",
        "df":df_customer,
        "save":"Tables/silver/dim_customer",
        "inc_col":"ModifiedDate"
    },
    {
        "table_name":"customer_feed",
        "df":df_customer_feed,
        "save":"Tables/silver/dim_customer_feed",
        "inc_col":"ModifiedDate"
    },
    {
        "table_name":"lead",
        "df":df_lead,
        "save":"Tables/silver/dim_lead",
        "inc_col":"ModifiedDate"
    },
    {
        "table_name":"policy",
        "df":df_policy,
        "save":"Tables/silver/dim_policy",
        "inc_col":"ModifiedDate"
    },
    {
        "table_name":"policy_endo",
        "df":df_policy_endo,
        "save":"Tables/silver/dim_policy_endo",
        "inc_col":"ModifiedDate"
    },
    {
        "table_name":"premium_p",
        "df":df_premium_p,
        "save":"Tables/silver/fct_premium_p",
        "inc_col":"ModifiedDate"
    },
    {
        "table_name":"product",
        "df":df_product,
        "save":"Tables/silver/dim_product",
        "inc_col":"ModifiedDate"
    },
    {
        "table_name":"product_c",
        "df":df_product_c,
        "save":"Tables/silver/dim_product_c",
        "inc_col":"ModifiedDate"
    },
    {
        "table_name":"service",
        "df":df_service,
        "save":"Tables/silver/dim_service",
        "inc_col":"ModifiedDate"
    }
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"Pipeline Started..."
spark.sql(f"""
insert into control.pipeline_log values(
    '{run_id}',
    'Full Load',
    CURRENT_TIMESTAMP(),
    NULL,
    'Running'
)
""")

for table in table_config:
    table_name = table["table_name"]
    df = table["df"]
    save = table["save"]
    inc_col = table["inc_col"]
    print(f"Process started....")
    print(f"Table Name: {table_name}")
    print(f"="*75)
    try:
        print(f"Step:1 Extracting Watermark value....")
        last_wt = spark.sql(f"""
        select last_watermark_value from control.watermark where table_name = '{table_name}'
        """)
        print(f"Step 1.1 Watermark value extracted for {table_name} successfully...")
        if last_wt is not None :
            print(f"New WaterMark value found for: {table_name}..Processing..!")
            last_updated = last_wt.collect()[0][0]
            print(f"Last WaterMark value for: {table_name} : Date: {last_updated}")
            incremental_df = df.filter(col(inc_col)>lit(last_updated))
        else:
            print(f"No watermark value found for :{table_name} so going with full load...")
            incremental_df = df
        source_count = incremental_df.count()
        if source_count >0:
            print(f"New Rows found for :{table_name} Processesing...")
        else:
            print(f"No New Rows found for {table_name}.. Looking New table..")
            print("Looking New Table..")
            continue
            
        #Standardization...
        print(f"Step 2: Data Standardization Initiated...")
        if table_name == 'customer':
            incremental_df = incremental_df.withColumn('CustomerCode2', upper(col('CustomerCode')))
        elif table_name == 'product':
            incremental_df = incremental_df.withColumn('ProductName2', upper(col('ProductName')))
        elif table_name == 'product_c':
            incremental_df = incremental_df.withColumn('CategoryName2', upper(col('CategoryName')))
        print(f"Step 2.1 Data Standardization Completed Successfully....")
        #Dq_Rules
        print(f"Step 3: Data Quality Intitiated...")
        dq_condition = dq_rules.get(table_name)
        valid_df = incremental_df.filter(dq_condition)
        invalid_df = incremental_df.filter(~dq_condition)
        valid_count = valid_df.count()
        invalid_count = invalid_df.count()
        dq_score = float("{:.2f}".format((valid_count/source_count)*100))
        invalid_score= float("{:.2f}".format((invalid_count/source_count)*100))
        print(f"Valid Rows: {valid_count}")
        print(f"Invalid Rows: {invalid_count}")
        print(f"Dq_Score: {dq_score}")
        print(f"invalid_score: {invalid_score}")
        print(f"DQ Rules Completed Successfully....")
        #Quarantine Data Initiated
        print(f"Step 4: Quarantine Data Initiated...")
        quarantine_df = invalid_df.withColumn('table_name', lit(table_name))\
                            .withColumn('QR_reason', lit('DQ_Rules_Not_Met'))\
                            .withColumn('QR_date', current_timestamp())\
                            .withColumn('QR_rows', lit(invalid_count))
        print(f"Step 4.1 Quarantine_df Prepares Sucecssfully...")
        quarantine_df.write.format('delta').mode('append').option('mergeSchema','true').save(f"Tables/quarantine_tables/{table_name}")
        print(f"Step 4.2 Quarantine Table Save Successfully... ")
        print(f"Step 5: Notification Table initiated for Quarantine Rows")
        spark.sql(f"""
        insert into control.notification_log values(
            '{run_id}',
            '{table_name}',
            'Warning',
            'Succcess',
            CURRENT_TIMESTAMP()
        )
        """)
        print(f"Step 5:1 Notification table Completed Successfully...")
        print(f"Step 6: DQ Table Initiated...")
        spark.sql(f"""
        insert into control.dq_log values(
            '{run_id}',
            '{table_name}',
            {source_count},
            {valid_count},
            {invalid_count},
            {dq_score},
            {invalid_score},
            'Success',
            CURRENT_TIMESTAMP()
        )
        """)
        print(f"Step 6.1 DQ Table Completed Successfully....!")
        print(f"Step 7: Incremental Table Initiated...!")
        valid_df.write.format('delta').mode('append').save(save)
        print(f"Step 7.1: Incremental Table save Completed Successfully...")
        print(f"Water Mark table Initiated...")
        df_wt = incremental_df.agg(max(inc_col).alias('max_dt')).first()['max_dt']
        print(f"Last Water Mark Value:{last_updated}")
        print(f"Current Water Mark Value: {df_wt}")
        spark.sql(f"""
        update control.watermark
        set last_watermark_value = TIMESTAMP('{df_wt}')
        where table_name = '{table_name}'
        """)
        print(f"Step 7.2: WaterMark table updated successfully...")
        print(f"Step 8: Audit Table Initiated Successfully...!")
        spark.sql(f"""
        insert into control.audit_log values(
            '{run_id}',
            '{table_name}',
            'Incremental',
            {source_count},
            'Success',
            CURRENT_TIMESTAMP()
        )
        """)
        print(f"Step 8.1 Audit Table Completed Successfully...!")
    except Exception as e:
        print(f"="*28)
        print(f"Error Occur..")
        import traceback
        error_message =( str(e).replace("'","' '").replace("\n"," "))
        traceback.print_exc()
        error_type = type(e).__name__
        print(f"Error message: {error_message}")
        print(f"Error Message Type: {error_type}")

        print(f"Step 9: Error Audit Table Initiated...")
        spark.sql(f"""
        insert into control.audit_log values(
            '{run_id}',
            '{table_name}',
            'Incremental',
            0,
            'Failed',
            CURRENT_TIMESTAMP()
        )
        """)
        print(f"Step 9.1 Error Audit table Completed Successfully...")
        print(f"Step 10: Error Table Initiated....")
        spark.sql(f"""
        insert into control.error_log values(
            '{run_id}',
            '{table_name}',
            '{error_message}',
            '{error_type}',
            current_timestamp()
        )
        """)
        print(f"Step 10.1 Error Table Completed Successfully...")

print(f"Pipeline Ends...")
spark.sql(f"""
update control.pipeline_log
set end_time = CURRENT_TIMESTAMP(),
    status = 'Success'
    where run_id = '{run_id}'
""")




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from notebookutils import notebook
import json

summary = f"""
Pipeline Status : Success

Run ID : {run_id}

Source Records : {source_count}
Valid Records : {valid_count}
Invalid Records : {invalid_count}

DQ Score : {dq_score}%

Pipeline execution completed successfully.
"""

result = {
    "summary": summary
}

notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

from notebookutils import notebook
from uuid import uuid4
import json

# Create Run Id if not already available
try:
    run_id
except:
    run_id = str(uuid4())

# Default values if variables do not exist
try:
    source_count
except:
    source_count = 0

try:
    valid_count
except:
    valid_count = 0

try:
    invalid_count
except:
    invalid_count = 0

try:
    dq_score
except:
    dq_score = 0

summary = f"""
<b>Insurance DB Pipeline Execution Summary</b><br><br>

Status : Success<br>
Run ID : {run_id}<br><br>

Source Records : {source_count}<br>
Valid Records : {valid_count}<br>
Invalid Records : {invalid_count}<br><br>

DQ Score : {dq_score}%<br><br>

Pipeline execution completed successfully.<br><br>

Regards,<br>
Data Engineering Team
"""

result = {
    "summary": summary
}

notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
