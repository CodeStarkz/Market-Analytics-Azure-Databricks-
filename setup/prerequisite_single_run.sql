USE CATALOG `market-analytics-catalog`;
CREATE SCHEMA IF NOT EXISTS process_run_logs;
CREATE TABLE IF NOT EXISTS `market-analytics-catalog`.process_run_logs.deltalakehouserun (
    process_name string, 
    process_start_time timestamp, 
    process_end_time timestamp,
    date_in_file DATE,
    process_duration double, 
    processed_date DATE,
    process_status string);
