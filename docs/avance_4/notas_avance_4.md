# Notas de trabajo - Avance 4

## Objetivo del avance
Automatizar con Apache Airflow la ingesta batch de datos climáticos actuales, la ejecución del job PySpark `weather_unified` y la publicación del resultado final en las capas `processed` y `gold` del Data Lake en S3.

## Estrategia técnica elegida
Se reutilizará la estrategia validada en el Avance 3:
- descarga de inputs desde S3 a la EC2 mediante AWS CLI
- ejecución local del job Spark con `spark-submit`
- escritura local de la salida en Parquet
- carga del resultado a S3
- promoción posterior a la capa gold

Esto evita complejidad adicional con configuraciones más avanzadas de acceso directo entre Spark y S3.

## Nota técnica: por qué no se utilizará `s3a://` en esta versión
Aunque Spark puede leer y escribir directamente en S3 mediante rutas `s3a://`, para este proyecto se decidió no usarlo en la primera versión del pipeline por las siguientes razones:
- requiere configuración adicional de Hadoop/Spark
- puede requerir jars y dependencias extra, como `hadoop-aws`
- aumenta la complejidad de credenciales y compatibilidades
- no es necesario para cumplir con el objetivo del avance

Dado que en el Avance 3 ya se validó exitosamente una estrategia simple basada en descarga local + procesamiento local + carga a S3, se prioriza esa alternativa por ser más estable, más fácil de explicar y de menor riesgo operativo.

## Nombre propuesto del DAG
`weather_batch_orchestrator`

## Entradas del pipeline

### Históricos
- `s3://pi-m4-avelazquez/raw/historicos/`

### Raw actual generado por Airbyte
- `s3://pi-m4-avelazquez/raw/api/openweather/onecall_current/`
- `s3://pi-m4-avelazquez/raw/api/openweather/patagonia_onecall_current/`

### Fuente estructurada auxiliar
- catálogo local del proyecto: `locations_catalog.csv`

## Salidas del pipeline

### Capa processed
- `s3://pi-m4-avelazquez/processed/weather_unified/`

### Capa gold
Ruta elegida:
- `s3://pi-m4-avelazquez/gold/analitica/weather_unified/`

## Justificación de la ruta gold elegida
Se utilizará `gold/analitica/weather_unified/` porque el dataset unificado ya queda curado, integrado y listo para consumo analítico.

## Flujo propuesto del DAG
1. Inicio
2. Validar variables de entorno y rutas base
3. Descargar históricos desde S3 a carpeta local temporal
4. Descargar raw actual desde S3 a carpeta local temporal
5. Ejecutar job PySpark `weather_unified_job.py`
6. Validar que la salida local exista y contenga archivos Parquet
7. Subir resultado a `processed/weather_unified/<run_id>/`
8. Promover/copy resultado a `gold/analitica/weather_unified/<run_id>/`
9. Fin

## Convención de ejecución
Cada corrida tendrá un identificador de ejecución (`run_id`) para dejar trazabilidad en S3.

## Política inicial del DAG
- ejecución manual primero
- `catchup = False`
- `retries = 2`
- `retry_delay = 5 minutos`

## Validaciones mínimas esperadas
- existencia de archivos de entrada descargados
- ejecución exitosa de `spark-submit`
- existencia de archivos de salida Parquet
- presencia del resultado en `processed`
- presencia del resultado en `gold`

## Decisión para la primera versión
La primera versión del DAG será manual (`schedule = None`).
Después de validar una corrida manual exitosa, se evaluará agregar programación automática.