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

#CREAR MENSAJERIA  ""EMULACION DE KAFTA O MQTT O EVENTHUB""
import json
import os 
import uuid 
import random 
import time 
from datetime import datetime 

#definir la creacion de los mensajes (Json)
carpeta_salida = "/lakehouse/default/Files/msg_json"
num_mensajes = 7
seg_espera = 2

#verificar que la carpeta existe
os.makedirs(carpeta_salida, exist_ok=True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#crear un ciclo for para generar los archivos JSON

for i in range(num_mensajes):
    #variables generales
    now = datetime.utcnow()
    timestamp_str = now.strftime("%Y%m%dT%H%M%S")

    #estructura del mensaje
    registro = {
        "id":str(uuid.uuid4()),
        "temp":round(random.uniform(12.0, 35.0), 2),
        "wind_speed":round(random.uniform(1.0, 17.0), 2),
        "timestamp": now.isoformat()
    }

    #construir el archivo/fichero JSON
    filename = f"sensor_{timestamp_str}.json"
    filepath = os.path.join(carpeta_salida,filename)

    #materializar el archivo JSON
    with open(filepath,"w") as f:
        json.dump(registro, f)

    #mensaje de funcionamiento
    print(f"OK-[{i+1}/{num_mensajes}] Genero: {filename}")
    time.sleep(seg_espera)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
