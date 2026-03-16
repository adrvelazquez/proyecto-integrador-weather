# Mapeo de históricos hacia weather_unified

## Origen analizado
Archivos JSON históricos de OpenWeather:
- Riohacha_11_538415.json
- Patagonia_-41.json

## Hallazgos clave
- El tipo raíz del JSON es `list`.
- Cada archivo contiene 8784 registros.
- Cada registro representa una observación climática.
- Los datos históricos ya contienen latitud, longitud, timestamp y variables meteorológicas.
- Para completar atributos de negocio/estandarización (`location_id`, `region`, `country`, `timezone_name`) se usará el catálogo estructurado `locations_catalog.csv`.

## Estrategia de transformación
1. Leer el JSON histórico como múltiples registros.
2. Expandir y seleccionar los campos meteorológicos necesarios.
3. Extraer el primer elemento de `weather`.
4. Enriquecer con el catálogo de ubicaciones.
5. Generar el dataset final con nombres estandarizados en snake_case.
6. Marcar `data_source = historical`.

## Mapeo de campos

| Campo destino | Campo origen histórico | Transformación |
|---|---|---|
| location_id | catálogo | join por lat/lon o nombre de ubicación |
| location_name | city_name | renombrar |
| region | catálogo | join con catálogo |
| country | catálogo | join con catálogo |
| lat | lat | renombrar/castear |
| lon | lon | renombrar/castear |
| timezone_name | catálogo | join con catálogo |
| observation_ts | dt | convertir unix epoch a timestamp |
| observation_date | dt | derivar fecha desde timestamp |
| temp_c | main.temp | extraer de struct `main` |
| feels_like_c | main.feels_like | extraer de struct `main` |
| temp_min_c | main.temp_min | extraer de struct `main` |
| temp_max_c | main.temp_max | extraer de struct `main` |
| pressure_hpa | main.pressure | extraer de struct `main` |
| humidity_pct | main.humidity | extraer de struct `main` |
| wind_speed_ms | wind.speed | extraer de struct `wind` |
| wind_deg | wind.deg | extraer de struct `wind` |
| clouds_pct | clouds.all | extraer de struct `clouds` |
| weather_main | weather[0].main | extraer primer elemento del array |
| weather_description | weather[0].description | extraer primer elemento del array |
| sunrise_ts | no disponible | dejar null en históricos |
| sunset_ts | no disponible | dejar null en históricos |
| data_source | valor fijo | `'historical'` |
| ingestion_date | fecha de carga | `current_date()` |

## Observaciones
- En los históricos inspeccionados no se observaron `sunrise` ni `sunset`.
- `timezone` existe en el JSON histórico como offset numérico, pero el dataset final usará `timezone_name` desde el catálogo estructurado para mantener consistencia.
- `rain` y `snow` aparecen vacíos o nulos en los ejemplos inspeccionados, por lo que no forman parte del contrato principal del dataset final.

## Resultado esperado
Una vez implementada la normalización histórica en PySpark, cada registro histórico quedará listo para unirse con los datos actuales bajo la misma estructura.
