use catalog `market-analytics-catalog` ;

create schema if not exists `bronze` ;

create table bronze.daily_pricing(

DATE_OF_PRICING string,
ROW_ID string ,
STATE_NAME string,
MARKET_NAME string ,
PRODUCTGROUP_NAME string,
PRODUCT_NAME string,
VARIETY string,
ORIGIN string ,
ARRIVAL_IN_TONNES string,
MINIMUM_PRICE string,
MAXIMUM_PRICE string,
MODAL_PRICE string
)
using csv options(
    delimiter ',',
    header true    
) Location 'abfss://bronze@stoageformarketanalytics.dfs.core.windows.net/daily-pricing/csv'
