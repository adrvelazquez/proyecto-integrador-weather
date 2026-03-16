# Diseño del dataset unificado - Avance 3

## Objetivo
Definir la estructura del dataset final que será generado por PySpark a partir de:
- datos históricos en JSON
- datos actuales/raw provenientes de OpenWeather
- catálogo estructurado de ubicaciones (`locations_catalog.csv`)

## Nombre propuesto del dataset de salida
weather_unified

## Formato de salida
Parquet

## Propósito
Unificar y normalizar los datos climáticos para que luego puedan ser consumidos por procesos posteriores de análisis, orquestación y visualización.

## Fuentes de entrada
1. Históricos JSON cargados previamente a S3.
2. Datos actuales/raw obtenidos desde OpenWeather.
3. Catálogo estructurado local con datos de referencia de ubicaciones.

## Criterio de integración
Se unifican registros históricos y actuales bajo una misma estructura tabular.
Se agrega una columna `data_source` para identificar el origen del registro.

## Dataset de salida esperado
Una tabla/dataset en formato Parquet con granularidad de observación climática por ubicación y timestamp.

## Columnas principales esperadas
- location_id
- location_name
- region
- country
- lat
- lon
- timezone_name
- observation_ts
- observation_date
- temp_c
- feels_like_c
- temp_min_c
- temp_max_c
- pressure_hpa
- humidity_pct
- wind_speed_ms
- wind_deg
- clouds_pct
- weather_main
- weather_description
- sunrise_ts
- sunset_ts
- data_source
- ingestion_date

## Reglas generales
- Los nombres de columnas deben quedar en snake_case.
- Los timestamps deben quedar normalizados.
- Las temperaturas deben quedar en grados Celsius.
- Debe conservarse trazabilidad del origen del dato.
- La estructura debe ser consistente para históricos y datos actuales.

## Nota para siguientes pasos
En el próximo paso se preparará el esqueleto del job PySpark usando este contrato como guía.
