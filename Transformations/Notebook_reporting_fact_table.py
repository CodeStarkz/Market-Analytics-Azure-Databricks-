# Databricks notebook source
# MAGIC
# MAGIC %md
# MAGIC | SOURCE_TABLE_NAME | SOURCE_COLUMN_NAME | REPORTING_TABLE_NAME | REPORTING_COLUMN_NAME | TRANSFORMATION RULE | CONDITIONS |
# MAGIC | --- | --- |--- | --- |--- |--- |
# MAGIC | silver.daily_pricing_silver	| DATE_OF_PRICING	|reporting_fact_daily_pricing_gold| DATE_ID| Lookup Source DATE_OF_PRICING value against CALENDAR_DATE value on reporting_dim_date_gold table and select DATE_ID | Identify New/Changed Records From the Source |
# MAGIC | silver.daily_pricing_silver	| STATE_NAME	|reporting_fact_daily_pricing_gold| STATE_ID| Lookup Source STATE_NAME value against STATE_NAME value on reporting_dim_state_gold table and select STATE_ID |  |
# MAGIC | silver.daily_pricing_silver	| MARKET_NAME	|reporting_fact_daily_pricing_gold| MARKET_ID| Lookup Source MARKET_NAME value against MARKET_NAME value on reporting_dim_market_gold table and select MARKET_ID |  |
# MAGIC | silver.daily_pricing_silver	| PRODUCTGROUP_NAME , PRODUCT_NAME	|reporting_fact_daily_pricing_gold| PRODUCT_ID| Lookup Source PRODUCTGROUP_NAME and PRODUCT_NAME values against PRODUCTGROUP_NAME and PRODUCT_NAME values on reporting_dim_prduct_gold table and select PRODUCT_ID |  |
# MAGIC | silver.daily_pricing_silver	| VARIETY	|reporting_fact_daily_pricing_gold| VARIETY_ID| Lookup Source VARIETY value against VARIETY value on reporting_dim_variety_gold table and select VARIETY_ID |  |
# MAGIC | silver.daily_pricing_silver	| ROW_ID	|reporting_fact_daily_pricing_gold| ROW_ID| Direct Mapping |  |
# MAGIC | silver.daily_pricing_silver	| ARRIVAL_IN_TONNES	|reporting_fact_daily_pricing_gold| ARRIVAL_IN_TONNES| Direct Mapping |  |
# MAGIC | silver.daily_pricing_silver	| MINIMUM_PRICE	|reporting_fact_daily_pricing_gold| MINIMUM_PRICE| Direct Mapping |  |
# MAGIC | silver.daily_pricing_silver	| MAXIMUM_PRICE	|reporting_fact_daily_pricing_gold| MAXIMUM_PRICE| Direct Mapping |  |
# MAGIC | silver.daily_pricing_silver	| MODAL_PRICE	|reporting_fact_daily_pricing_gold| MODAL_PRICE| Direct Mapping |  |
# MAGIC | DERIVED	| DERIVED	|reporting_fact_daily_pricing_gold	| lakehouse_inserted_date	| Load current_timestamp() | |
# MAGIC | DERIVED	| DERIVED	|reporting_fact_daily_pricing_gold	| lakehouse_updated_date	| Load current_timestamp() | |
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC use catalog `market-analytics-catalog`;
# MAGIC select DATE_ID
# MAGIC
# MAGIC from `market-analytics-catalog`.silver.daily_pricing_silver as silverfact
# MAGIC left join gold.reporting_dim_date_gold
# MAGIC on silverfact.DATE_OF_PRICING = gold.reporting_dim_date_gold.CALENDAR_DATE
# MAGIC where silverfact.LAKEHOUSE_UPDATED_DATE > (
# MAGIC     select nvl(max(process_start_time), '1900-01-01') from `market-analytics-catalog`.process_run_logs.deltalakehouserun
# MAGIC     
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC dateDim.DATE_ID
# MAGIC ,stateDIM.STATE_ID
# MAGIC ,marketDim.MARKET_ID
# MAGIC ,productDim.PRODUCT_ID
# MAGIC ,varieytyDim.VARIETY_ID
# MAGIC ,silverFact.ROW_ID
# MAGIC ,silverFact.ARRIVAL_IN_TONNES
# MAGIC ,silverFact.MINIMUM_PRICE
# MAGIC ,silverFact.MAXIMUM_PRICE
# MAGIC ,silverFact.MODAL_PRICE
# MAGIC ,current_timestamp()
# MAGIC ,current_timestamp()
# MAGIC FROM silver.daily_pricing_silver silverFact
# MAGIC LEFT OUTER JOIN gold.reporting_dim_date_gold dateDim
# MAGIC on silverFact.DATE_OF_PRICING = dateDim.CALENDAR_DATE
# MAGIC LEFT OUTER JOIN gold.reporting_dim_state_gold stateDim
# MAGIC on silverFact.STATE_NAME = stateDim.STATE_NAME
# MAGIC LEFT OUTER JOIN gold.reporting_dim_market_gold marketDim
# MAGIC on silverFact.MARKET_NAME = marketDim.MARKET_NAME
# MAGIC LEFT OUTER JOIN gold.reporting_dim_product_gold productDim
# MAGIC on silverFact.PRODUCT_NAME = productDim.PRODUCT_NAME
# MAGIC AND silverFact.PRODUCTGROUP_NAME = productDim.PRODUCTGROUP_NAME
# MAGIC LEFT OUTER JOIN gold.reporting_dim_variety_gold varieytyDim
# MAGIC on silverFact.VARIETY = varieytyDim.VARIETY
# MAGIC WHERE silverFact.lakehouse_updated_date > (SELECT nvl(max(process_start_time),'1900-01-01') FROM process_run_logs.deltalakehouserun 
# MAGIC WHERE process_name = 'reportingFactTableLoad' AND process_status = 'Completed' );
# MAGIC
# MAGIC INSERT INTO gold.reporting_fact_daily_pricing_gold
# MAGIC SELECT
# MAGIC dateDim.DATE_ID
# MAGIC ,stateDIM.STATE_ID
# MAGIC ,marketDim.MARKET_ID
# MAGIC ,productDim.PRODUCT_ID
# MAGIC ,varieytyDim.VARIETY_ID
# MAGIC ,silverFact.ROW_ID
# MAGIC ,silverFact.ARRIVAL_IN_TONNES
# MAGIC ,silverFact.MINIMUM_PRICE
# MAGIC ,silverFact.MAXIMUM_PRICE
# MAGIC ,silverFact.MODAL_PRICE
# MAGIC ,current_timestamp()
# MAGIC ,current_timestamp()
# MAGIC FROM silver.daily_pricing_silver silverFact
# MAGIC LEFT OUTER JOIN gold.reporting_dim_date_gold dateDim
# MAGIC on silverFact.DATE_OF_PRICING = dateDim.CALENDAR_DATE
# MAGIC LEFT OUTER JOIN gold.reporting_dim_state_gold stateDim
# MAGIC on silverFact.STATE_NAME = stateDim.STATE_NAME
# MAGIC LEFT OUTER JOIN gold.reporting_dim_market_gold marketDim
# MAGIC on silverFact.MARKET_NAME = marketDim.MARKET_NAME
# MAGIC LEFT OUTER JOIN gold.reporting_dim_product_gold productDim
# MAGIC on silverFact.PRODUCT_NAME = productDim.PRODUCT_NAME
# MAGIC AND silverFact.PRODUCTGROUP_NAME = productDim.PRODUCTGROUP_NAME
# MAGIC LEFT OUTER JOIN gold.reporting_dim_variety_gold varieytyDim
# MAGIC on silverFact.VARIETY = varieytyDim.VARIETY
# MAGIC WHERE silverFact.lakehouse_updated_date > (SELECT nvl(max(process_start_time),'1900-01-01') FROM process_run_logs.deltalakehouserun 
# MAGIC WHERE process_name = 'reportingFactTableLoad' AND process_status = 'Completed' );
# MAGIC
# MAGIC
# MAGIC SELECT * FROM gold.reporting_fact_daily_pricing_gold;
# MAGIC
# MAGIC INSERT INTO  process_run_logs.deltalakehouserun(process_name,process_start_time,process_status)
# MAGIC SELECT 'reportingFactTableLoad' , max(lakehouse_updated_date) ,'Completed' FROM silver.daily_pricing_silver

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct(DATE_ID) from gold.reporting_fact_daily_pricing_gold;

# COMMAND ----------

