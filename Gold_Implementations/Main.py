# Databricks notebook source
# MAGIC %run "./00_Common_Utilities"

# COMMAND ----------

# DBTITLE 1,Run 01_Dim_Date
# MAGIC %run "./Dimensions/01_Dim_Date"

# COMMAND ----------

# DBTITLE 1,Run 02_Dim_Employee
# MAGIC %run "./Dimensions/02_Dim_Employee"

# COMMAND ----------

# DBTITLE 1,Run 03_Dim_Territory
# MAGIC %run "./Dimensions/03_Dim_Territory"

# COMMAND ----------

# DBTITLE 1,Run 04_Dim_Brand
# MAGIC %run "./Dimensions/04_Dim_Brand"

# COMMAND ----------

# DBTITLE 1,Run 05_Dim_Doctor
# MAGIC %run "./Dimensions/05_Dim_Doctor"

# COMMAND ----------

# DBTITLE 1,Run 06_Dim_Retailer
# MAGIC %run "./Dimensions/06_Dim_Retailer"

# COMMAND ----------

# DBTITLE 1,Run 01_Fact_Doctor_Visit
# MAGIC %run "./Facts/01_Fact_Doctor_Visit"

# COMMAND ----------

# DBTITLE 1,Run 02_Fact_Sample_Distribution
# MAGIC %run "./Facts/02_Fact_Sample_Distribution"

# COMMAND ----------

# DBTITLE 1,Run 03_Fact_Sales
# MAGIC %run "./Facts/03_Fact_Sales"

# COMMAND ----------

# DBTITLE 1,Run 04_Fact_Prescription
# MAGIC %run "./Facts/04_Fact_Prescription"

# COMMAND ----------

# DBTITLE 1,Run 05_Fact_Training
# MAGIC %run "./Facts/05_Fact_Training"

# COMMAND ----------

# DBTITLE 1,Run 06_Fact_MTP
# MAGIC %run "./Facts/06_Fact_MTP"

# COMMAND ----------

# DBTITLE 1,Run 07_Fact_Route
# MAGIC %run "./Facts/07_Fact_Route"

# COMMAND ----------

# DBTITLE 1,Run 08_Fact_Geo_Validation
# MAGIC %run "./Facts/08_Fact_Geo_Validation"

# COMMAND ----------

# DBTITLE 1,Run 09_Fact_FSO_Performance
# MAGIC %run "./Facts/09_Fact_FSO_Performance"

# COMMAND ----------

# DBTITLE 1,Run 10_Fact_Certification
# MAGIC %run "./Facts/10_Fact_Certification"