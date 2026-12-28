# Databricks notebook source
# DBTITLE 1,Declaring Parameters
from datetime import datetime
dbutils.widgets.text('source_file_url','')
dbutils.widgets.text('source_sink_layer','')
dbutils.widgets.text('process_name','daily_pricing_ingest')
dbutils.widgets.text('date_in_file','')
dbutils.widgets.text('current_run_date',datetime.now().strftime("%Y-%m-%d"))
process_start_time = datetime.now()


# COMMAND ----------

import pandas as pd 


# COMMAND ----------

# DBTITLE 1,Attaching_source_and_sink_path
source_file_url=dbutils.widgets.get('source_file_url')
source_sink_layer = dbutils.widgets.get('source_sink_layer')
#print(source_file_url)
#print(source_sink_layer)

# COMMAND ----------

daily_pricing = pd.read_csv(source_file_url)
daily_pricing['DATE_OF_PRICING'].mode()
dbutils.widgets.text('date_in_file',str(daily_pricing['DATE_OF_PRICING'].mode().iloc[0]))
#print(daily_pricing['DATE_OF_PRICING'].mode())

#daily_pricing.head()

# COMMAND ----------

from pyspark.sql.functions import lit
from datetime import datetime
spark_df = (spark.createDataFrame(daily_pricing).withColumn('ingested_time',lit(datetime.now())))

spark_df.printSchema()

# COMMAND ----------

# DBTITLE 1,writing_dataframe_at_bronze_layer
(spark_df.
 write.mode("append").
 option("header","True").
 csv(source_sink_layer)
 
 
 )

# COMMAND ----------

#dbutils.fs.rm(source_sink_layer, recurse=True)
#dbutils.fs.ls(source_sink_layer)

# COMMAND ----------

# DBTITLE 1,block moved to SQL editor coz needed only once
# MAGIC %md
# MAGIC """USE CATALOG `market-analytics-catalog`;
# MAGIC CREATE SCHEMA IF NOT EXISTS process_run_logs;
# MAGIC CREATE TABLE IF NOT EXISTS `market-analytics-catalog`.process_run_logs.deltalakehouserun (
# MAGIC     process_name string, 
# MAGIC     process_start_time timestamp, 
# MAGIC     process_end_time timestamp,
# MAGIC     date_in_file DATE,
# MAGIC     process_duration double, 
# MAGIC     processed_date DATE,
# MAGIC     process_status string);
# MAGIC """

# COMMAND ----------


process_name=dbutils.widgets.get("process_name")
process_end_time = datetime.now()
process_start_time_str = process_start_time if isinstance(process_start_time, str) else process_start_time.strftime('%Y-%m-%d %H:%M:%S')
process_start_time = datetime.strptime(process_start_time_str, '%Y-%m-%d %H:%M:%S')
process_duration = process_end_time - process_start_time
process_start_time = process_start_time.strftime("%Y-%m-%d %H:%M:%S")
process_status = "Success"
processed_date = dbutils.widgets.get('current_run_date')
process_end_time = process_end_time.strftime("%Y-%m-%d %H:%M:%S")
process_duration = process_duration.total_seconds()
date_in_file = dbutils.widgets.get('date_in_file')


# COMMAND ----------

# DBTITLE 1,inserting_run_details_into_logtable
process_isert_sql= f"""
INSERT INTO `market-analytics-catalog`.process_run_logs.deltalakehouserun VALUES(
    '{process_name}',
    '{process_start_time}',
    '{process_end_time}',
    to_date('{date_in_file}', 'MM/dd/yyyy'),
    '{process_duration}',
    '{processed_date or datetime.now().strftime('%Y-%m-%d')}',
    '{process_status}'
    )
"""
spark.sql(process_isert_sql)


# COMMAND ----------

#display(spark.sql("select * from `market-analytics-catalog`.process_run_logs.deltalakehouserun"))

# COMMAND ----------

# DBTITLE 1,updating_parameter_with_next_rundates
next_expected_date_in_file= spark.sql(
    f"""
    select max(date_in_file) +1 as last_good_run_with_data from `market-analytics-catalog`.process_run_logs.deltalakehouserun
    """
)
dbutils.widgets.text(
    "next_expected_date_in_file",
    next_expected_date_in_file.first()[0].strftime("%m/%d/%Y")
)

# COMMAND ----------

