# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "89e96cd1-e650-4dbf-b680-56df2459391d",
# META       "default_lakehouse_name": "gold_wcl",
# META       "default_lakehouse_workspace_id": "0fb31dcd-c416-4463-bd90-6a5ba627b962",
# META       "known_lakehouses": [
# META         {
# META           "id": "89e96cd1-e650-4dbf-b680-56df2459391d"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# CELDA 1: Importar librerías necesarias
# ============================================================================
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# Librerías para análisis temporal
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
from datetime import datetime, timedelta

# Librerías para ARIMA
from statsmodels.tsa.arima.model import ARIMA
from statsmodels.tsa.stattools import adfuller, acf, pacf
from statsmodels.graphics.tsaplots import plot_acf, plot_pacf
from statsmodels.tsa.seasonal import seasonal_decompose

# Métricas
from sklearn.metrics import mean_squared_error, mean_absolute_error, r2_score

import warnings
warnings.filterwarnings('ignore')

print("✓ Librerías importadas correctamente")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 2: Cargar datos desde Delta Lake
# ============================================================================
# Leer la tabla Delta desde el lakehouse
df_spark = spark.read.format("delta").table("gold_wcl.dbo.ml_training_agregacion_temp_dmc")

# Mostrar información básica
print(f"Total de registros: {df_spark.count():,}")
print(f"Columnas: {df_spark.columns}")
df_spark.printSchema()

# Vista previa
display(df_spark.limit(20))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 3: Exploración inicial de datos
# ============================================================================
# Estadísticas descriptivas
print("=" * 80)
print("ESTADÍSTICAS DESCRIPTIVAS")
print("=" * 80)
display(df_spark.select("t_maxima", "t_minima").describe())

# Verificar valores nulos
print("\n" + "=" * 80)
print("VALORES NULOS")
print("=" * 80)
null_counts = df_spark.select(
    [count(when(col(c).isNull(), c)).alias(c) for c in df_spark.columns]
)
display(null_counts)

# Distribución por estación
print("\n" + "=" * 80)
print("DISTRIBUCIÓN POR ESTACIÓN")
print("=" * 80)
display(df_spark.groupBy("nombreEstacion").count().orderBy(desc("count")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 4: Preparación de datos para análisis temporal
# ============================================================================
# Convertir a Pandas para trabajar con ARIMA
df_pandas = df_spark.toPandas()

# Crear columna de fecha completa desde Periodo
# Formato esperado: "1996 - 9" -> año-mes
def parse_periodo(periodo):
    try:
        parts = periodo.strip().split('-')
        year = int(parts[0].strip())
        month = int(parts[1].strip())
        # Usar el primer día del mes
        return pd.Timestamp(year=year, month=month, day=1)
    except:
        return pd.NaT

df_pandas['fecha'] = df_pandas['Periodo'].apply(parse_periodo)

# Eliminar registros sin fecha válida
df_pandas = df_pandas.dropna(subset=['fecha'])

# Ordenar por fecha
df_pandas = df_pandas.sort_values('fecha')

print(f"Registros después de limpieza: {len(df_pandas):,}")
print(f"Rango de fechas: {df_pandas['fecha'].min()} a {df_pandas['fecha'].max()}")
print(f"\nPrimeros registros:")
display(df_pandas.head(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 5: Análisis exploratorio de series temporales
# ============================================================================
# Filtrar por estación principal (Quinta Normal, Santiago)
df_estacion = df_pandas[df_pandas['nombreEstacion'] == 'Quinta Normal, Santiago'].copy()
df_estacion = df_estacion.set_index('fecha')
df_estacion = df_estacion.sort_index()

print(f"Registros para Quinta Normal, Santiago: {len(df_estacion)}")

# Crear gráfico de series temporales
fig, axes = plt.subplots(2, 1, figsize=(15, 10))

# T_Maxima
axes[0].plot(df_estacion.index, df_estacion['t_maxima'], 
             color='red', linewidth=1, label='T_Maxima')
axes[0].set_title('Serie Temporal - Temperatura Máxima', fontsize=14, fontweight='bold')
axes[0].set_xlabel('Fecha')
axes[0].set_ylabel('Temperatura (°C)')
axes[0].legend()
axes[0].grid(True, alpha=0.3)

# T_Minima
axes[1].plot(df_estacion.index, df_estacion['t_minima'], 
             color='blue', linewidth=1, label='T_Minima')
axes[1].set_title('Serie Temporal - Temperatura Mínima', fontsize=14, fontweight='bold')
axes[1].set_xlabel('Fecha')
axes[1].set_ylabel('Temperatura (°C)')
axes[1].legend()
axes[1].grid(True, alpha=0.3)

plt.tight_layout()
plt.show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 6: Test de Estacionariedad (Augmented Dickey-Fuller)
# ============================================================================
def test_estacionariedad(serie, nombre):
    """Ejecuta test ADF para verificar estacionariedad"""
    print(f"\n{'=' * 80}")
    print(f"TEST DE ESTACIONARIEDAD - {nombre}")
    print('=' * 80)
    
    # Test ADF
    resultado = adfuller(serie.dropna())
    
    print(f'Estadístico ADF: {resultado[0]:.6f}')
    print(f'p-value: {resultado[1]:.6f}')
    print(f'Valores críticos:')
    for key, value in resultado[4].items():
        print(f'\t{key}: {value:.3f}')
    
    if resultado[1] <= 0.05:
        print(f"\n✓ La serie ES ESTACIONARIA (p-value <= 0.05)")
        return True
    else:
        print(f"\n✗ La serie NO ES ESTACIONARIA (p-value > 0.05)")
        print("  → Se requiere diferenciación")
        return False

# Test para T_Maxima
es_estacionaria_max = test_estacionariedad(df_estacion['t_maxima'], 'T_MAXIMA')

# Test para T_Minima
es_estacionaria_min = test_estacionariedad(df_estacion['t_minima'], 'T_MINIMA')



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 7: Análisis ACF y PACF para determinar parámetros ARIMA
# ============================================================================
def plot_acf_pacf(serie, nombre, lags=40):
    """Grafica ACF y PACF para identificar parámetros p y q"""
    fig, axes = plt.subplots(2, 1, figsize=(15, 8))
    
    # ACF
    plot_acf(serie.dropna(), lags=lags, ax=axes[0])
    axes[0].set_title(f'Autocorrelación (ACF) - {nombre}', fontsize=12, fontweight='bold')
    
    # PACF
    plot_pacf(serie.dropna(), lags=lags, ax=axes[1])
    axes[1].set_title(f'Autocorrelación Parcial (PACF) - {nombre}', fontsize=12, fontweight='bold')
    
    plt.tight_layout()
    plt.show()

# Gráficos para T_Maxima
print("ANÁLISIS ACF/PACF - TEMPERATURA MÁXIMA")
plot_acf_pacf(df_estacion['t_maxima'], 'T_Maxima')

# Gráficos para T_Minima
print("\nANÁLISIS ACF/PACF - TEMPERATURA MÍNIMA")
plot_acf_pacf(df_estacion['t_minima'], 'T_Minima')



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 8: Descomposición estacional de las series
# ============================================================================
# Descomposición para T_Maxima
decomposition_max = seasonal_decompose(
    df_estacion['t_maxima'].dropna(), 
    model='additive', 
    period=12  # Periodo anual (12 meses)
)

fig = decomposition_max.plot()
fig.set_size_inches(15, 10)
fig.suptitle('Descomposición Estacional - T_Maxima', fontsize=16, fontweight='bold', y=1.02)
plt.tight_layout()
plt.show()

# Descomposición para T_Minima
decomposition_min = seasonal_decompose(
    df_estacion['t_minima'].dropna(), 
    model='additive', 
    period=12
)

fig = decomposition_min.plot()
fig.set_size_inches(15, 10)
fig.suptitle('Descomposición Estacional - T_Minima', fontsize=16, fontweight='bold', y=1.02)
plt.tight_layout()
plt.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 9: División de datos en entrenamiento y prueba
# ============================================================================
# Definir proporción de entrenamiento (80-20)
train_size = int(len(df_estacion) * 0.8)

# Series de entrenamiento
train_maxima = df_estacion['t_maxima'].iloc[:train_size]
train_minima = df_estacion['t_minima'].iloc[:train_size]

# Series de prueba
test_maxima = df_estacion['t_maxima'].iloc[train_size:]
test_minima = df_estacion['t_minima'].iloc[train_size:]

print("=" * 80)
print("DIVISIÓN DE DATOS")
print("=" * 80)
print(f"Total de registros: {len(df_estacion)}")
print(f"Entrenamiento: {len(train_maxima)} ({len(train_maxima)/len(df_estacion)*100:.1f}%)")
print(f"Prueba: {len(test_maxima)} ({len(test_maxima)/len(df_estacion)*100:.1f}%)")
print(f"\nPeriodo de entrenamiento: {train_maxima.index[0]} a {train_maxima.index[-1]}")
print(f"Periodo de prueba: {test_maxima.index[0]} a {test_maxima.index[-1]}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 10: Búsqueda de mejores parámetros ARIMA (Grid Search)
# ============================================================================
def buscar_mejor_arima(serie_train, serie_test, nombre, p_range, d_range, q_range):
    """
    Búsqueda de mejores parámetros ARIMA usando grid search
    """
    print(f"\n{'=' * 80}")
    print(f"BÚSQUEDA DE PARÁMETROS ÓPTIMOS - {nombre}")
    print('=' * 80)
    
    mejor_aic = np.inf
    mejor_orden = None
    mejor_modelo = None
    resultados = []
    
    total_combinaciones = len(p_range) * len(d_range) * len(q_range)
    combinacion_actual = 0
    
    for p in p_range:
        for d in d_range:
            for q in q_range:
                combinacion_actual += 1
                try:
                    # Entrenar modelo ARIMA
                    modelo = ARIMA(serie_train, order=(p, d, q))
                    modelo_fit = modelo.fit()
                    
                    # Guardar si es el mejor
                    if modelo_fit.aic < mejor_aic:
                        mejor_aic = modelo_fit.aic
                        mejor_orden = (p, d, q)
                        mejor_modelo = modelo_fit
                    
                    resultados.append({
                        'orden': (p, d, q),
                        'aic': modelo_fit.aic,
                        'bic': modelo_fit.bic
                    })
                    
                    if combinacion_actual % 10 == 0:
                        print(f"Progreso: {combinacion_actual}/{total_combinaciones} - Mejor AIC: {mejor_aic:.2f} {mejor_orden}")
                    
                except Exception as e:
                    continue
    
    print(f"\n✓ Búsqueda completada")
    print(f"Mejor orden ARIMA: {mejor_orden}")
    print(f"Mejor AIC: {mejor_aic:.2f}")
    
    # Mostrar top 5 modelos
    df_resultados = pd.DataFrame(resultados).sort_values('aic').head(10)
    print(f"\nTop 10 mejores modelos:")
    display(df_resultados)
    
    return mejor_modelo, mejor_orden

# Rangos de parámetros a probar
p_values = range(0, 4)  # AR
d_values = range(0, 3)  # Diferenciación
q_values = range(0, 4)  # MA

# Búsqueda para T_Maxima
modelo_maxima, orden_maxima = buscar_mejor_arima(
    train_maxima, test_maxima, 'T_MAXIMA',
    p_values, d_values, q_values
)

# Búsqueda para T_Minima
modelo_minima, orden_minima = buscar_mejor_arima(
    train_minima, test_minima, 'T_MINIMA',
    p_values, d_values, q_values
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 11: Entrenar modelos ARIMA finales
# ============================================================================
print("=" * 80)
print("ENTRENAMIENTO DE MODELOS ARIMA FINALES")
print("=" * 80)

# Modelo para T_Maxima
print(f"\n→ Entrenando ARIMA{orden_maxima} para T_Maxima...")
modelo_final_maxima = ARIMA(train_maxima, order=orden_maxima)
modelo_fit_maxima = modelo_final_maxima.fit()

print("\nResumen del modelo T_Maxima:")
print(modelo_fit_maxima.summary())

# Modelo para T_Minima
print(f"\n→ Entrenando ARIMA{orden_minima} para T_Minima...")
modelo_final_minima = ARIMA(train_minima, order=orden_minima)
modelo_fit_minima = modelo_final_minima.fit()

print("\nResumen del modelo T_Minima:")
print(modelo_fit_minima.summary())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 12: Realizar predicciones
# ============================================================================
print("=" * 80)
print("GENERANDO PREDICCIONES")
print("=" * 80)

# Predicciones para T_Maxima
predicciones_maxima = modelo_fit_maxima.forecast(steps=len(test_maxima))

# Predicciones para T_Minima
predicciones_minima = modelo_fit_minima.forecast(steps=len(test_minima))

print(f"✓ Predicciones generadas para {len(test_maxima)} periodos")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 13: Evaluación de modelos
# ============================================================================
def evaluar_modelo(y_true, y_pred, nombre):
    """Calcula métricas de evaluación"""
    mse = mean_squared_error(y_true, y_pred)
    rmse = np.sqrt(mse)
    mae = mean_absolute_error(y_true, y_pred)
    r2 = r2_score(y_true, y_pred)
    mape = np.mean(np.abs((y_true - y_pred) / y_true)) * 100
    
    print(f"\n{'=' * 80}")
    print(f"MÉTRICAS DE EVALUACIÓN - {nombre}")
    print('=' * 80)
    print(f"MSE (Error Cuadrático Medio):     {mse:.4f}")
    print(f"RMSE (Raíz del MSE):              {rmse:.4f}")
    print(f"MAE (Error Absoluto Medio):       {mae:.4f}")
    print(f"R² (Coeficiente Determinación):   {r2:.4f}")
    print(f"MAPE (Error Porcentual Abs.):     {mape:.2f}%")
    
    return {
        'MSE': mse,
        'RMSE': rmse,
        'MAE': mae,
        'R2': r2,
        'MAPE': mape
    }

# Evaluar T_Maxima
metricas_maxima = evaluar_modelo(test_maxima, predicciones_maxima, 'T_MAXIMA')

# Evaluar T_Minima
metricas_minima = evaluar_modelo(test_minima, predicciones_minima, 'T_MINIMA')


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 14: Visualización de predicciones vs valores reales
# ============================================================================
fig, axes = plt.subplots(2, 1, figsize=(16, 10))

# T_Maxima
axes[0].plot(train_maxima.index, train_maxima, 
             label='Entrenamiento', color='blue', linewidth=1.5)
axes[0].plot(test_maxima.index, test_maxima, 
             label='Real (Test)', color='green', linewidth=2)
axes[0].plot(test_maxima.index, predicciones_maxima, 
             label='Predicción', color='red', linewidth=2, linestyle='--')
axes[0].set_title(f'Predicción ARIMA{orden_maxima} - Temperatura Máxima', 
                  fontsize=14, fontweight='bold')
axes[0].set_xlabel('Fecha')
axes[0].set_ylabel('Temperatura (°C)')
axes[0].legend(loc='best')
axes[0].grid(True, alpha=0.3)

# T_Minima
axes[1].plot(train_minima.index, train_minima, 
             label='Entrenamiento', color='blue', linewidth=1.5)
axes[1].plot(test_minima.index, test_minima, 
             label='Real (Test)', color='green', linewidth=2)
axes[1].plot(test_minima.index, predicciones_minima, 
             label='Predicción', color='red', linewidth=2, linestyle='--')
axes[1].set_title(f'Predicción ARIMA{orden_minima} - Temperatura Mínima', 
                  fontsize=14, fontweight='bold')
axes[1].set_xlabel('Fecha')
axes[1].set_ylabel('Temperatura (°C)')
axes[1].legend(loc='best')
axes[1].grid(True, alpha=0.3)

plt.tight_layout()
plt.show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 15: Análisis de residuales
# ============================================================================
fig, axes = plt.subplots(2, 2, figsize=(16, 10))

# Residuales T_Maxima
residuales_maxima = test_maxima.values - predicciones_maxima
axes[0, 0].plot(residuales_maxima, color='red', linewidth=1)
axes[0, 0].axhline(y=0, color='black', linestyle='--', linewidth=1)
axes[0, 0].set_title('Residuales - T_Maxima', fontweight='bold')
axes[0, 0].set_xlabel('Observación')
axes[0, 0].set_ylabel('Residual')
axes[0, 0].grid(True, alpha=0.3)

axes[0, 1].hist(residuales_maxima, bins=20, color='red', alpha=0.7, edgecolor='black')
axes[0, 1].set_title('Distribución de Residuales - T_Maxima', fontweight='bold')
axes[0, 1].set_xlabel('Residual')
axes[0, 1].set_ylabel('Frecuencia')
axes[0, 1].grid(True, alpha=0.3)

# Residuales T_Minima
residuales_minima = test_minima.values - predicciones_minima
axes[1, 0].plot(residuales_minima, color='blue', linewidth=1)
axes[1, 0].axhline(y=0, color='black', linestyle='--', linewidth=1)
axes[1, 0].set_title('Residuales - T_Minima', fontweight='bold')
axes[1, 0].set_xlabel('Observación')
axes[1, 0].set_ylabel('Residual')
axes[1, 0].grid(True, alpha=0.3)

axes[1, 1].hist(residuales_minima, bins=20, color='blue', alpha=0.7, edgecolor='black')
axes[1, 1].set_title('Distribución de Residuales - T_Minima', fontweight='bold')
axes[1, 1].set_xlabel('Residual')
axes[1, 1].set_ylabel('Frecuencia')
axes[1, 1].grid(True, alpha=0.3)

plt.tight_layout()
plt.show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 16: Predicción futura (próximos 12 meses)
# ============================================================================
# Reentrenar con todos los datos para predicción futura
print("=" * 80)
print("PREDICCIÓN FUTURA - PRÓXIMOS 12 MESES")
print("=" * 80)

# Modelo completo T_Maxima
modelo_completo_maxima = ARIMA(df_estacion['t_maxima'], order=orden_maxima)
fit_completo_maxima = modelo_completo_maxima.fit()

# Modelo completo T_Minima
modelo_completo_minima = ARIMA(df_estacion['t_minima'], order=orden_minima)
fit_completo_minima = modelo_completo_minima.fit()

# Predicciones futuras
periodos_futuros = 12
forecast_maxima = fit_completo_maxima.forecast(steps=periodos_futuros)
forecast_minima = fit_completo_minima.forecast(steps=periodos_futuros)

# Crear fechas futuras
ultima_fecha = df_estacion.index[-1]
fechas_futuras = pd.date_range(
    start=ultima_fecha + pd.DateOffset(months=1), 
    periods=periodos_futuros, 
    freq='MS'
)

# DataFrame con predicciones
df_forecast = pd.DataFrame({
    'Fecha': fechas_futuras,
    'T_Maxima_Prediccion': forecast_maxima.values,
    'T_Minima_Prediccion': forecast_minima.values
})

print(f"\nPredicciones para los próximos {periodos_futuros} meses:")
display(df_forecast)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 17: Visualización de predicciones futuras
# ============================================================================
fig, axes = plt.subplots(2, 1, figsize=(16, 10))

# T_Maxima
axes[0].plot(df_estacion.index, df_estacion['t_maxima'], 
             label='Histórico', color='blue', linewidth=1.5)
axes[0].plot(fechas_futuras, forecast_maxima, 
             label='Predicción Futura', color='red', linewidth=2, 
             linestyle='--', marker='o')
axes[0].set_title('Predicción Futura - Temperatura Máxima (12 meses)', 
                  fontsize=14, fontweight='bold')
axes[0].set_xlabel('Fecha')
axes[0].set_ylabel('Temperatura (°C)')
axes[0].legend(loc='best')
axes[0].grid(True, alpha=0.3)

# T_Minima
axes[1].plot(df_estacion.index, df_estacion['t_minima'], 
             label='Histórico', color='blue', linewidth=1.5)
axes[1].plot(fechas_futuras, forecast_minima, 
             label='Predicción Futura', color='red', linewidth=2, 
             linestyle='--', marker='o')
axes[1].set_title('Predicción Futura - Temperatura Mínima (12 meses)', 
                  fontsize=14, fontweight='bold')
axes[1].set_xlabel('Fecha')
axes[1].set_ylabel('Temperatura (°C)')
axes[1].legend(loc='best')
axes[1].grid(True, alpha=0.3)

plt.tight_layout()
plt.show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 18: Guardar resultados en Delta Lake
# ============================================================================
print("=" * 80)
print("GUARDANDO RESULTADOS EN DELTA LAKE")
print("=" * 80)

# Convertir predicciones futuras a Spark DataFrame
df_forecast_spark = spark.createDataFrame(df_forecast)

# Agregar metadatos
df_forecast_final = df_forecast_spark.withColumn(
    "CodigoNacional", lit(330020)
).withColumn(
    "nombreEstacion", lit("Quinta Normal, Santiago")
).withColumn(
    "modelo_maxima", lit(f"ARIMA{orden_maxima}")
).withColumn(
    "modelo_minima", lit(f"ARIMA{orden_minima}")
).withColumn(
    "fecha_generacion", current_timestamp()
).withColumn(
    "rmse_maxima", lit(metricas_maxima['RMSE'])
).withColumn(
    "rmse_minima", lit(metricas_minima['RMSE'])
).withColumn(
    "r2_maxima", lit(metricas_maxima['R2'])
).withColumn(
    "r2_minima", lit(metricas_minima['R2'])
)

# Guardar en Delta Lake
tabla_salida = "gold_wcl.dbo.predicciones_temperatura_arima"

df_forecast_final.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(tabla_salida)

print(f"✓ Predicciones guardadas en tabla: {tabla_salida}")
display(df_forecast_final)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELDA 19: Resumen final y conclusiones
# ============================================================================
print("=" * 80)
print("RESUMEN FINAL DEL MODELO ARIMA")
print("=" * 80)

resumen = f"""
╔════════════════════════════════════════════════════════════════════════════╗
║                    RESUMEN DE MODELOS ARIMA - TEMPERATURAS                 ║
╚════════════════════════════════════════════════════════════════════════════╝

📊 DATOS PROCESADOS:
   • Estación: Quinta Normal, Santiago
   • Total de registros: {len(df_estacion)}
   • Periodo: {df_estacion.index[0].strftime('%Y-%m')} a {df_estacion.index[-1].strftime('%Y-%m')}
   • Entrenamiento: {len(train_maxima)} registros ({len(train_maxima)/len(df_estacion)*100:.1f}%)
   • Prueba: {len(test_maxima)} registros ({len(test_maxima)/len(df_estacion)*100:.1f}%)

🌡️  TEMPERATURA MÁXIMA:
   • Modelo: ARIMA{orden_maxima}
   • RMSE: {metricas_maxima['RMSE']:.4f}°C
   • MAE: {metricas_maxima['MAE']:.4f}°C
   • R²: {metricas_maxima['R2']:.4f}
   • MAPE: {metricas_maxima['MAPE']:.2f}%

❄️  TEMPERATURA MÍNIMA:
   • Modelo: ARIMA{orden_minima}
   • RMSE: {metricas_minima['RMSE']:.4f}°C
   • MAE: {metricas_minima['MAE']:.4f}°C
   • R²: {metricas_minima['R2']:.4f}
   • MAPE: {metricas_minima['MAPE']:.2f}%

🔮 PREDICCIONES FUTURAS:
   • Periodos predichos: {periodos_futuros} meses
   • Desde: {fechas_futuras[0].strftime('%Y-%m')}
   • Hasta: {fechas_futuras[-1].strftime('%Y-%m')}
   • Tabla Delta: {tabla_salida}

💾 ALMACENAMIENTO:
   • Lakehouse: gold_wcl
   • Tabla predicciones: {tabla_salida}
   • Formato: Delta Lake

✅ MODELO COMPLETADO EXITOSAMENTE
"""

print(resumen)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
