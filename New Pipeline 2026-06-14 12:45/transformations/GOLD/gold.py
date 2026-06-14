from pyspark import pipelines as dp
from pyspark.sql.functions import *

@dp.materialized_view()
def gold_attendance():
    df=spark.read.table("silver_attendance")
    
    # Get login times (IN events)
    login_df = df.filter(col("event_type") == "IN").groupBy("employee_id","date").agg(min("time").alias("login_time"))
    
    # Get logout times (OUT events)
    logout_df = df.filter(col("event_type") == "OUT").groupBy("employee_id","date").agg(max("time").alias("logout_time"))
    
    # Join login and logout times
    result_df = login_df.join(logout_df, ["employee_id", "date"], "left")
    result_df = result_df.withColumn("work_hours",(unix_timestamp("logout_time", "HH:mm:ss") - unix_timestamp("login_time", "HH:mm:ss")) / 3600)
    result_df = result_df.select("employee_id","date","login_time","logout_time","work_hours")
    
    return result_df
