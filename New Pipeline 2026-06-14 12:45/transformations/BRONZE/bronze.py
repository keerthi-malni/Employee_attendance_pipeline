from pyspark import pipelines as dp
from pyspark.sql.functions import *


@dp.table()
def bronze_attendance():
    df= spark.readStream.table('emp.source.employee')
    df= df.withColumn("bronze_ingest_time",current_timestamp())\
        .select ("*","_metadata.file_name")

    return df
