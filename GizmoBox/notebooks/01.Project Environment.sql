-- Databricks notebook source
-- MAGIC %md
-- MAGIC # PROJECT ENVIRONMENT FOR CIRCUITBOX DATA LAKEHOUSE

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1.Create External location

-- COMMAND ----------

CREATE EXTERNAL LOCATION IF NOT EXISTS dea_course_ext_dl_circuitbox
URL 'abfss://gizmobox@databrickscoursenavextdl.dfs.core.windows.net/'
WITH (STORAGE CREDENTIAL `databricks-course-sc` )
COMMENT 'External location for the circuitbox data lakehouse'

-- COMMAND ----------

-- MAGIC %fs ls 'abfss://gizmobox@databrickscoursenavextdl.dfs.core.windows.net/'

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2.Create Catalog

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS gizmobox
MANAGED LOCATION 'abfss://gizmobox@databrickscoursenavextdl.dfs.core.windows.net/'

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3.Create Schemas

-- COMMAND ----------

USE CATALOG gizmobox;
CREATE SCHEMA IF NOT EXISTS landing
MANAGED LOCATION 'abfss://gizmobox@databrickscoursenavextdl.dfs.core.windows.net/landing';
CREATE SCHEMA IF NOT EXISTS lakehouse
MANAGED LOCATION 'abfss://gizmobox@databrickscoursenavextdl.dfs.core.windows.net/lakehouse';

-- COMMAND ----------

SHOW SCHEMAS

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4.Create Volume

-- COMMAND ----------

USE CATALOG gizmobox;
USE SCHEMA landing;
CREATE EXTERNAL VOLUME IF NOT EXISTS operational_data
LOCATION 'abfss://gizmobox@databrickscoursenavextdl.dfs.core.windows.net/landing/operational_data';

-- COMMAND ----------

-- MAGIC %fs ls 'abfss://gizmobox@databrickscoursenavextdl.dfs.core.windows.net/landing/operational_data'