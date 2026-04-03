from databricks.connect import DatabricksSession
spark = DatabricksSession.builder.getOrCreate()
spark.sql("select 'Hello World' as message").show()