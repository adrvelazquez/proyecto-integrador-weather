# Notas iniciales - Avance 3

## Objetivo
Procesar con PySpark los datos climáticos históricos y actuales para generar datasets estructurados en formato Parquet, listos para análisis posterior.

## Estrategia de bajo costo
- Evitar EMR y Databricks.
- Usar una sola instancia EC2 para Spark.
- Ejecutar con spark-submit.
- Mantener el procesamiento sobre archivos pequeños y controlados.

## Fuente estructurada de apoyo
Se crea `data/reference/locations_catalog.csv` para enriquecer y estandarizar las ubicaciones:
- Riohacha
- Patagonia

## Salidas esperadas más adelante
- dataset clima normalizado
- dataset con métricas energéticas derivadas
