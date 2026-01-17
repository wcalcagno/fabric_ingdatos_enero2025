# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "0930ce48-88eb-4116-ae95-2a2cc155b363",
# META       "default_lakehouse_name": "bronze_wcl",
# META       "default_lakehouse_workspace_id": "0fb31dcd-c416-4463-bd90-6a5ba627b962",
# META       "known_lakehouses": [
# META         {
# META           "id": "bad6b860-d55f-4db5-9862-683be9663c4f"
# META         },
# META         {
# META           "id": "0930ce48-88eb-4116-ae95-2a2cc155b363"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Lectura de tabla de origen

df_origen = spark.read.table("bronze_wcl.dbo.temperatura_dmc")
display(df_origen)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Transformacion o eliminacion de columnas y datos
df_filtrado = df_origen.select("time","Ts_Valor", "CodigoNacional")

#cambiar tipo de datos CodigoNacional de float a int 
from pyspark.sql.functions import col

df_filtrado = df_origen.select(
    col("time"),
    col("Ts_Valor"),
    col("CodigoNacional").cast("int").alias("CodigoNacional")
)


display(df_filtrado)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# guardar el resultado en silver
# cuando guardamos siempre en spark pasamos, mode, format, option, saveAsTable

df_filtrado.write\
    .option("overwriteSchema","true")\
    .mode("overwrite")\
    .format("delta")\
    .saveAsTable("silver_wcl.dbo.ft_temperatura_dmc")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#editar el campo codigonacional en la tabla de dimensiones

from pyspark.sql.functions import col
df_dim_estaciones = spark.read.table("silver_wcl.dbo.dim_estaciones")
df_dim_est_corregido = df_dim_estaciones.select(
    col("latitud"),
    col("longitud"),
    col("CodigoNacional").cast("int").alias("CodigoNacional"),
    col("nombreEstacion")
)

df_dim_est_corregido.write\
    .option("overwriteSchema","true")\
    .mode("overwrite")\
    .format("delta")\
    .saveAsTable("silver_wcl.dbo.dim_estaciones")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
