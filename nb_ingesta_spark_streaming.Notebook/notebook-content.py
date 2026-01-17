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
# META           "id": "0930ce48-88eb-4116-ae95-2a2cc155b363"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

#Notebook de ingesta mensajes de sensores en microbatching

from pyspark.sql.types import StructType, StringType, DoubleType, TimestampType
import os
import json
import pyspark.sql.functions  as F
import time 

#configuracion
ruta_origen = "Files/msg_json"
nombre_tabla = "dbo.sensores_simulados"

#esquema del archivo de mensajeria capturada (datos del JSON de origen)
esquema_archivo = StructType()\
    .add("id",StringType())\
    .add("temp",DoubleType())\
    .add("wind_speed",DoubleType())\
    .add("timestamp", TimestampType())

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {nombre_tabla} (
    id STRING,
    temp DOUBLE,
    wind_speed DOUBLE,
    timestamp TIMESTAMP,
    ts_process TIMESTAMP
) USING DELTA
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#leer el archivo de origen
ruta_chequeo = "Files/msg_chequeo"

archivo_raiz = spark.readStream\
    .schema(esquema_archivo)\
    .option("maxFilePerTrigger",1)\
    .json(ruta_origen)

#agregar un campo de datos "cuando se abrio o leyo el archivo"
archivo_df = archivo_raiz.withColumn("ts_process",F.current_timestamp())


#escribimos el contenido del archivo en la tabla delta 
deltastream = archivo_df\
    .writeStream\
    .format("delta")\
    .outputMode("append")\
    .option("mergeSchema", True)\
    .option("checkpointLocation", ruta_chequeo)\
    .start(f"Tables/{nombre_tabla}")
#    .toTable(nombre_tabla)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#comandos de automatizacion
archivo_raiz.isStreaming

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

deltastream.isActive

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

deltastream.status

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

deltastream.lastProgress

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

deltastream.stop()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dfst = spark.sql(
"""
SELECT * FROM bronze_wcl.dbo.sensores_simulados
""")
dfst.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
