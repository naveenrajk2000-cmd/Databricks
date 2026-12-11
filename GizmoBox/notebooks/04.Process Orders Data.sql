-- Databricks notebook source
-- MAGIC %md
-- MAGIC # PROCESS ORDERS DATA

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1.Ingest the data into the data lakehouse

-- COMMAND ----------


CREATE OR REFRESH STREAMING TABLE bronze_orders
    COMMENT 'orders file ingested to datalake house'
    TBLPROPERTIES ('quality' = 'bronze')
AS
SELECT *, _metadata.file_path AS file_path, CURRENT_TIMESTAMP AS ingestion_timestamp
FROM cloud_files(
    '/Volumes/gizmobox/landing/operational_data/orders/',
    'json',
    map('cloudFiles.inferColumnTypes', 'true')
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2.Perform data quality checks and tranform the data as required - silver_orders_clean

-- COMMAND ----------


CREATE OR REFRESH STREAMING TABLE silver_orders_clean(
CONSTRAINT valid_customer_id EXPECT(customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
CONSTRAINT valid_order_id EXPECT(order_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
CONSTRAINT valid_order_status EXPECT(order_status IN ('Pending', 'Shipped', 'Cancelled','Completed')),
CONSTRAINT valid_payment_method EXPECT(payment_method IN ('Credit Card', 'Bank Transfer', 'Paypal'))
)
COMMENT 'cleansed orders data'
TBLPROPERTIES('quality' = 'silver')
AS
SELECT order_id,
      customer_id,
      CAST(order_timestamp AS TIMESTAMP) AS order_timestamp,
      payment_method,
      items,
      order_status
    
FROM STREAM(LIVE.bronze_orders);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3.Explode the item arrays from the order object - silver_orders

-- COMMAND ----------


CREATE OR REFRESH STREAMING TABLE silver_orders
AS
SELECT order_id,
       customer_id,
       order_timestamp,
       payment_method,
       order_status,
       item.item_id,
       item.name AS item_name,
       item.price AS item_price,
       item.quantity AS item_quantity,
       item.category AS item_category
FROM(SELECT order_id,
            customer_id,
            order_timestamp,
            payment_method,
            order_status,
            explode(items) AS item
            FROM STREAM(LIVE.silver_orders_clean));