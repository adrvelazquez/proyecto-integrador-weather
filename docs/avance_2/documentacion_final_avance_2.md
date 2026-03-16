# Documentación final - Avance 2

## 1. Introducción
En este avance se implementó la ingesta batch de datos climáticos actuales desde la API pública OpenWeather hacia la capa raw del Data Lake en AWS S3, utilizando Airbyte Cloud como herramienta de extracción y carga.

## 2. Objetivo del Avance 2
Configurar y validar una ingesta batch desde una API meteorológica pública hacia AWS S3, dejando operativa la extracción manual, la escritura en raw y la trazabilidad básica de la carga.

## 3. Alcance realizado
En este avance se realizó:
- preparación de la estructura local de trabajo para la ingesta
- definición del alcance del avance y registro de notas técnicas
- alta y validación de la suscripción a OpenWeather One Call API 3.0
- prueba manual del endpoint desde PowerShell
- configuración del destino S3 en Airbyte Cloud
- creación de un conector personalizado en Airbyte Builder
- creación de dos sources, una por ubicación
- creación de dos connections manuales hacia el mismo destino S3
- ejecución y validación de syncs manuales
- validación del formato raw generado por Airbyte en S3
- exportación del YAML del conector personalizado

## 4. Alcance acordado y preparación local
Se preparó la estructura local del Avance 2 dentro del proyecto y se dejó documentado el alcance de trabajo. Por indicación del profesor, en este avance se trabajó únicamente con la API pública OpenWeather y se omitió la parte de PostgreSQL pública.

**Captura:** estructura de carpetas del Avance 2 en VS Code.

![Estructura de carpetas del Avance 2 en VS Code](./img/01_estructura_carpetas_avance_2_vscode.png)

**Captura:** creación y verificación de carpetas desde terminal.

![Terminal con carpetas del Avance 2](./img/02_terminal_carpetas_avance_2.png)

**Captura:** archivo inicial de notas de trabajo del Avance 2.

![Notas iniciales del Avance 2](./img/03_notas_iniciales_avance_2.png)

## 5. Validación de la fuente OpenWeather
Se activó la suscripción a OpenWeather One Call API 3.0 con límite máximo de 1.000 llamadas por día, suficiente para este proyecto en modalidad manual. Luego se obtuvo la API key y se validó el endpoint mediante una consulta manual desde PowerShell usando coordenadas de prueba correspondientes a Riohacha.

**Captura:** suscripción a OpenWeather One Call API 3.0.

![Suscripción a OpenWeather One Call API 3.0](./img/04_openweather_suscripcion_onecall.png)

**Captura:** obtención de la API key en OpenWeather.

![API key de OpenWeather](./img/05_openweather_api_key.png)

**Captura:** prueba exitosa del endpoint desde PowerShell.

![Prueba de la API OpenWeather desde terminal](./img/06_prueba_api_openweather_terminal.png)

## 6. Configuración de credenciales AWS y destino S3
Se utilizaron credenciales del usuario técnico `airbnb-etl` para conectar Airbyte con el bucket S3 del proyecto. Se configuró un destino S3 apuntando al bucket `pi-m4-avelazquez`, en la región `us-east-1`, con escritura en la ruta `raw/api/openweather`.

**Captura:** credenciales de seguridad del usuario técnico `airbnb-etl`.

![Credenciales de seguridad del usuario airbnb-etl](./img/07_iam_airbnb_etl_security_credentials.png)

**Captura:** bucket del proyecto y región configurada en AWS S3.

![Datos del bucket y región S3](./img/08_datos_bucket_region_s3.png)

**Captura:** destino S3 configurado en Airbyte.

![Destino S3 configurado en Airbyte](./img/09_airbyte_destino_s3_configurado.png)

## 7. Construcción del conector personalizado en Airbyte Builder
Debido a que la ingesta se realizó desde una API HTTP, se creó un conector personalizado en Airbyte Builder para consumir OpenWeather One Call API 3.0. Se definieron inputs reutilizables para `api_key`, `lat`, `lon` y `units`, se configuró el stream `onecall_current` y se validó el comportamiento con valores de prueba.

**Captura:** inputs definidos en Airbyte Builder.

![Inputs del conector en Airbyte Builder](./img/10_airbyte_builder_inputs_openweather.png)

**Captura:** configuración del stream `onecall_current`.

![Stream configurado en Airbyte Builder](./img/11_airbyte_builder_stream_openweather.png)

**Captura:** testing values utilizados para validar el conector.

![Testing values del conector OpenWeather](./img/12_airbyte_builder_testing_values_openweather.png)

**Captura:** conector personalizado publicado en Airbyte.

![Conector publicado en Airbyte Builder](./img/13_airbyte_builder_connector_publicado.png)

## 8. Sources creadas para cada ubicación
Se creó una source por ubicación, reutilizando el mismo conector publicado:
- `src_openweather_riohacha`
- `src_openweather_patagonia`

Cada source fue parametrizada con sus respectivas coordenadas y con unidades en sistema métrico.

**Captura:** source configurada para Riohacha.

![Source Riohacha configurada](./img/14_airbyte_source_riohacha_configurada.png)

**Captura:** source configurada para Patagonia.

![Source Patagonia configurada](./img/18_airbyte_source_patagonia_configurada.png)

## 9. Connections configuradas hacia S3 raw
Se crearon dos connections manuales hacia el mismo destination S3:
- `cn_openweather_riohacha_to_s3_raw`
- `cn_openweather_patagonia_to_s3_raw`

Para la segunda conexión fue necesario utilizar un `stream prefix` (`patagonia_`) porque Airbyte no permite que dos conexiones distintas escriban al mismo stream dentro del mismo destination.

**Captura:** connection configurada para Riohacha.

![Connection Riohacha configurada](./img/15_airbyte_connection_riohacha_configurada.png)

**Captura:** connection configurada para Patagonia con stream prefix.

![Connection Patagonia con stream prefix](./img/19_airbyte_connection_patagonia_con_stream_prefix.png)

## 10. Ejecución manual de las syncs
Se ejecutó una sync manual para cada conexión y ambas finalizaron exitosamente.

**Captura:** sync manual exitosa de Riohacha.

![Sync manual exitosa de Riohacha](./img/16_airbyte_sync_manual_exitosa.png)

**Captura:** sync manual exitosa de Patagonia.

![Sync manual exitosa de Patagonia](./img/20_airbyte_sync_patagonia_exitosa.png)

## 11. Validación de escritura en S3
Se comprobó que Airbyte escribió archivos en S3 dentro de la ruta base `raw/api/openweather/`, separando ambos streams de la siguiente manera:
- `raw/api/openweather/onecall_current/`
- `raw/api/openweather/patagonia_onecall_current/`

**Captura:** archivos generados en S3 para Riohacha.

![Archivos raw en S3 para Riohacha](./img/17_s3_raw_api_openweather_con_archivos.png)

**Captura:** archivos generados en S3 para Patagonia con stream prefix.

![Archivos raw en S3 para Patagonia](./img/21_s3_patagonia_stream_prefix_con_archivos.png)

## 12. Validación del formato raw generado por Airbyte
Se descargó y revisó un archivo de cada stream para verificar el formato de almacenamiento. Se comprobó que Airbyte almacenó los datos en archivos comprimidos y con estructura propia de Airbyte, incluyendo metadatos y el payload original de OpenWeather dentro del campo `_airbyte_data`.

Esto deja claro que, en el siguiente avance, el procesamiento deberá leer `_airbyte_data` para acceder al contenido meteorológico útil.

**Captura:** contenido raw generado para Riohacha.

![Contenido raw de Riohacha](./img/22_archivo_raw_riohacha_contenido.png)

**Captura:** contenido raw generado para Patagonia.

![Contenido raw de Patagonia](./img/23_archivo_raw_patagonia_contenido.png)

## 13. Validación operativa y métricas básicas
Se registraron métricas básicas de las syncs exitosas:

### Ejecución 1 - Riohacha
- Connection: `cn_openweather_riohacha_to_s3_raw`
- Estado: `Succeeded`
- Fecha/hora: `14 mar 2026, 12:47:08 p. m. ART`
- Stream: `onecall_current`
- Registros cargados: `1 loaded`
- Bytes procesados: no visibles en la captura

### Ejecución 2 - Patagonia
- Connection: `cn_openweather_patagonia_to_s3_raw`
- Estado: `Succeeded`
- Fecha/hora: `14 mar 2026, 1:12:07 p. m. ART`
- Stream: `patagonia_onecall_current`
- Registros cargados: `1 loaded`
- Bytes procesados: no visibles en la captura

**Captura:** métricas de sync de Riohacha.

![Logs y métricas de Riohacha](./img/24_airbyte_logs_sync_riohacha_metricas.png)

**Captura:** métricas de sync de Patagonia.

![Logs y métricas de Patagonia](./img/25_airbyte_logs_sync_patagonia_metricas.png)

## 14. Respaldo técnico del conector
Se exportó la definición YAML del conector personalizado `src_openweather_onecall` y se verificó que no contiene secretos visibles. Este archivo quedó guardado dentro del proyecto como respaldo técnico reproducible.

Ruta del archivo exportado:
- `ingestion/airbyte/openweather/src_openweather_onecall.yaml`

## 15. Resultado del Avance 2
Como resultado de este avance, quedó implementada y validada la ingesta batch de datos actuales desde OpenWeather hacia la capa raw del Data Lake en S3 mediante Airbyte Cloud. También quedó resuelto el uso de dos ubicaciones distintas, con streams separados y trazables dentro del mismo destino S3.

Esto deja preparado el entorno para continuar en el siguiente avance con el procesamiento de históricos y datos nuevos utilizando Spark.

## 16. Conclusión
El Avance 2 permitió completar exitosamente la etapa de ingesta batch del proyecto integrador. Se validó la conectividad con OpenWeather, la configuración de Airbyte, la escritura en S3 y la estructura real de los archivos raw. Con ello, el proyecto ya cuenta con datos históricos y datos actuales almacenados en el lake, listos para ser integrados y transformados en el Avance 3.
