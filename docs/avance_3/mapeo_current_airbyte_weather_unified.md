# Mapeo de current/raw Airbyte hacia weather_unified

## Contexto
En el Avance 2 se validó que Airbyte escribió los datos actuales de OpenWeather en S3 dentro de:
- raw/api/openweather/onecall_current/
- raw/api/openweather/patagonia_onecall_current/

También se validó que el payload útil de OpenWeather quedó dentro del campo `_airbyte_data`, junto con metadatos propios de Airbyte.

## Implicancia para Spark
La normalización de current no debe tomar columnas del root del archivo raw de Airbyte como si fueran datos meteorológicos planos.
Primero debe extraer `_airbyte_data` y desde allí seleccionar el contenido meteorológico útil.

## Suposición de trabajo razonable
Como la ingesta se hizo desde OpenWeather One Call API 3.0 con un stream `onecall_current`, el payload esperado dentro de `_airbyte_data` debería incluir:
- lat
- lon
- timezone
- timezone_offset
- current (struct)
- opcionalmente otros bloques como minutely, hourly, daily, alerts

Para este avance solo se usará el bloque `current`.

## Estrategia de transformación
1. Leer el raw generado por Airbyte.
2. Extraer `_airbyte_data`.
3. Tomar lat/lon/timezone desde `_airbyte_data`.
4. Tomar métricas desde `_airbyte_data.current`.
5. Extraer `weather[0]` desde `_airbyte_data.current.weather`.
6. Enriquecer con el catálogo `locations_catalog.csv`.
7. Marcar `data_source = current`.
8. Escribir con la misma estructura del dataset `weather_unified`.

## Mapeo propuesto

| Campo destino | Campo origen current | Transformación |
|---|---|---|
| location_id | catálogo | join por lat/lon |
| location_name | catálogo | join con catálogo |
| region | catálogo | join con catálogo |
| country | catálogo | join con catálogo |
| lat | _airbyte_data.lat | cast double |
| lon | _airbyte_data.lon | cast double |
| timezone_name | catálogo | join con catálogo |
| observation_ts | _airbyte_data.current.dt | unix epoch a timestamp |
| observation_date | _airbyte_data.current.dt | derivar fecha |
| temp_c | _airbyte_data.current.temp | extraer de current |
| feels_like_c | _airbyte_data.current.feels_like | extraer de current |
| temp_min_c | no disponible directo | dejar null |
| temp_max_c | no disponible directo | dejar null |
| pressure_hpa | _airbyte_data.current.pressure | extraer de current |
| humidity_pct | _airbyte_data.current.humidity | extraer de current |
| wind_speed_ms | _airbyte_data.current.wind_speed | extraer de current |
| wind_deg | _airbyte_data.current.wind_deg | extraer de current |
| clouds_pct | _airbyte_data.current.clouds | extraer de current |
| weather_main | _airbyte_data.current.weather[0].main | extraer primer elemento |
| weather_description | _airbyte_data.current.weather[0].description | extraer primer elemento |
| sunrise_ts | _airbyte_data.current.sunrise | unix epoch a timestamp |
| sunset_ts | _airbyte_data.current.sunset | unix epoch a timestamp |
| data_source | valor fijo | 'current' |
| ingestion_date | fecha de carga | current_date() |

## Notas
- Este mapeo está alineado con lo validado en Avance 2: el dato útil está en `_airbyte_data`.
- Si al inspeccionar un archivo raw real cambia algún nombre puntual, se ajustará el código, pero el contrato general ya queda definido.
- Para responder al negocio, este current servirá como snapshot reciente complementario a los históricos.

## Resultado esperado
Una fila por ejecución/stream de Airbyte, normalizada al mismo contrato de `weather_unified`.
