from pyspark import pipelines as dp
from pyspark.sql.functions import *

rule= {"valid_emp_id":"employee_id IS NOT NULL","valid_event_type":"event_type IN ('IN','OUT')"}

@dp.table()
@dp.expect_all(rule)
def silver_attendance():
    df= spark.readStream.table("bronze_attendance")
    df=df.withColumn("silver_ingest_time", current_timestamp())
    df= df.withColumn("date",to_date(col("event_time")))
    df=df.withColumn("time",date_format(col("event_time"), "HH:mm:ss"))
    df= df.dropDuplicates()
    return df
