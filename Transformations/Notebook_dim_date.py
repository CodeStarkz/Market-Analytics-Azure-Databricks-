# Databricks notebook source
!pip install pandas
import pandas as pd 

# COMMAND ----------

date = pd.date_range(
    '01/01/2023',
    '31/12/2023'
).to_frame()
display(date)

# COMMAND ----------

datesparkdf=spark.createDataFrame(date)
datesparkdf = datesparkdf.withColumnRenamed(
    '0',
    'calender_date'
).show()

# COMMAND ----------

from pyspark.sql.functions import regexp_replace, col, current_date

if datesparkdf is None:
    datesparkdf = spark.createDataFrame(date).withColumnRenamed('0', 'calender_date')

datesparkdf=datesparkdf.withColumn(
    'date_id',
    regexp_replace(col('calender_date'),'-','')
).withColumns(
    {
        'lakehouse_inserted_date': current_date(),
        'lakehouse_updated_date': current_date()
    }
)
display(datesparkdf)

# COMMAND ----------

datesparkdf.createOrReplaceTempView('datesparkdf')

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into `market-analytics-catalog`.gold.reporting_dim_date_gold
# MAGIC select * from datesparkdf;

# COMMAND ----------

