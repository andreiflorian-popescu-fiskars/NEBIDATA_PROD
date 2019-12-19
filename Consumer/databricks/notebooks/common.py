# Databricks notebook source
def make_azure_path(file_area, tablename, date_params):
    """
    Construct path to Datalake storage Gen1
    """ 
    assert file_area in set(["raw", "gold", "presentation"])
    
    # Only support for creating paths with no history (ie., no 
    # YYYY/MM/DD, nor YYYY/MM style paths)
    assert date_params == {}
    
    return 'dbfs:/mnt/root/consumerinsight/prod-%s/%s' % (file_area, tablename)
        
assert make_azure_path(file_area = "raw", tablename = "contact", date_params = {}) == 'dbfs:/mnt/root/consumerinsight/prod-raw/contact'    

# COMMAND ----------

def write_parquet(df, output_path):
    df.coalesce(1).write.mode("overwrite").parquet(output_path)
    
def write_to_gold(df, tablename):
    """
    For now do not support tables in gold with a history
    """
    write_parquet(df, make_azure_path(file_area = "gold", tablename = tablename, date_params = {}))

# COMMAND ----------

dbutils.fs.ls('dbfs:/mnt/root/consumerinsight/')

# COMMAND ----------

