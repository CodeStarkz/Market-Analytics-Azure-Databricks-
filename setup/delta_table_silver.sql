use catalog `market-analytics-catalog`;
create schema if not exists silver ;
drop table if exists silver.daily_pricing_silver ;
create table if not exists silver.daily_pricing_silver (
DATE_OF_PRICING string,
ROW_ID int ,
STATE_NAME string,
MARKET_NAME string ,
PRODUCTGROUP_NAME string,
PRODUCT_NAME string,
VARIETY string,
ORIGIN string ,
ARRIVAL_IN_TONNES decimal(10,2),
MINIMUM_PRICE decimal(36,2),
MAXIMUM_PRICE decimal(36,2),
MODAL_PRICE decimal(36,2),
LAKEHOUSE_INSERTED_DATE TIMESTAMP,
LAKEHOUSE_UPDATED_DATE TIMESTAMP

)
--TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
