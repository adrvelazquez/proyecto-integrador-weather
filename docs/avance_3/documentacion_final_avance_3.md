# Documentación final - Avance 3

## 1. Introducción
En este avance se implementó y validó el procesamiento batch de datos climáticos utilizando PySpark. Para ello se integraron tres insumos principales:
- datos históricos en formato JSON ya almacenados en la capa `raw`
- datos actuales provenientes de OpenWeather e ingeridos previamente con Airbyte hacia `raw`
- un catálogo estructurado de ubicaciones para estandarizar atributos de negocio

El resultado del avance fue la generación de un dataset unificado en formato Parquet, almacenado en la capa `processed` del Data Lake en AWS S3.

## 2. Objetivo del Avance 3
Diseñar, implementar y ejecutar un job PySpark capaz de:
- leer datos climáticos históricos y actuales desde el lake
- normalizarlos bajo un esquema común
- enriquecerlos con una fuente estructurada auxiliar
- escribir la salida procesada en formato Parquet dentro de la capa `processed`

## 3. Alcance realizado
En este avance se realizó:
- preparación de la estructura local de trabajo para Spark
- creación de un catálogo estructurado de ubicaciones
- definición del esquema objetivo del dataset unificado `weather_unified`
- inspección de la estructura real de los JSON históricos
- documentación del mapeo de históricos hacia el esquema final
- construcción del job PySpark modular `weather_unified_job.py`
- inspección de la estructura real del raw actual generado por Airbyte
- implementación de la normalización de históricos y current
- provisión de una instancia EC2 económica para ejecutar Spark
- instalación de Java 17 y Spark 3.5.8 en Amazon Linux 2023
- configuración de acceso a S3 mediante IAM Role adjunto a la instancia
- copia controlada de archivos a la EC2 y descarga local de inputs desde S3
- ejecución de prueba del job con `spark-submit`
- validación del resultado generado en Parquet
- carga de la salida procesada a la capa `processed` del bucket S3
- detención final de la instancia EC2 para evitar costo innecesario

## 4. Preparación local del Avance 3
Se creó la estructura de trabajo específica para Spark dentro del proyecto, dejando separadas las carpetas de jobs, utils y schemas. También se preparó la carpeta de documentación e imágenes del avance.

**Captura:** estructura de carpetas del Avance 3 en VS Code.

![Estructura de carpetas del Avance 3](./img/01_estructura_carpetas_avance_3.png)

**Captura:** creación y verificación inicial de carpetas y archivos desde terminal.

![Creación de carpetas y archivos del Avance 3](./img/02_terminal_creacion_carpetas_y_csv.png)

## 5. Fuente estructurada auxiliar para estandarización
Para enriquecer los datos climáticos con atributos estables de negocio, se creó un archivo estructurado `locations_catalog.csv`. Este catálogo cumplió un rol importante en el avance, ya que permitió asociar cada observación con:
- `location_id`
- `location_name`
- `region`
- `country`
- `timezone_name`

Se definieron dos ubicaciones de referencia:
- `RIO` → Riohacha, La Guajira, Colombia
- `PAT` → Patagonia, Rio Negro, Argentina

Esta decisión permitió cumplir con el criterio de combinar fuentes no estructuradas con una fuente estructurada de apoyo.

**Captura:** archivo `locations_catalog.csv` abierto en VS Code.

![Catálogo estructurado de ubicaciones](./img/03_locations_catalog_csv.png)

## 6. Diseño del dataset unificado `weather_unified`
Antes de ejecutar Spark se definió el contrato del dataset de salida. El objetivo fue evitar improvisaciones en el procesamiento y dejar explícito el esquema analítico final.

El dataset `weather_unified` fue planteado como una tabla unificada con granularidad de observación climática por ubicación y timestamp, con columnas como:
- identificación y atributos de ubicación
- fecha y hora de observación
- variables meteorológicas principales
- información de amanecer y atardecer cuando estuviera disponible
- trazabilidad de origen mediante `data_source`
- fecha de ingesta mediante `ingestion_date`

También se definió que la salida se escribiría en formato Parquet por ser un formato columnar, eficiente y estándar en ingeniería de datos.

**Captura:** esquema de columnas del dataset `weather_unified`.

![Esquema del dataset weather_unified](./img/04_schema_weather_unified_columns_csv.png)

## 7. Inspección de los datos históricos
Se desarrolló una inspección previa de los JSON históricos para entender su estructura real antes de programar la transformación.

La revisión permitió comprobar que:
- cada archivo histórico tiene como raíz una `list`
- cada archivo contiene `8784` registros
- cada registro representa una observación climática
- existen campos como `city_name`, `dt`, `lat`, `lon`, `main`, `weather`, `wind`, `clouds` y `timezone`

A partir de esta inspección se definió el mapeo hacia el esquema final de `weather_unified`.

**Captura:** inspección de la estructura de los JSON históricos.

![Inspección de los JSON históricos](./img/05_terminal_inspeccion_json_historicos.png)

## 8. Construcción del job PySpark
Se desarrolló el archivo principal `weather_unified_job.py` con una estructura modular para facilitar lectura, mantenimiento y posterior orquestación.

El job quedó organizado en funciones para:
- parseo de argumentos
- creación de sesión Spark
- lectura del catálogo de ubicaciones
- lectura de inputs JSON
- normalización de históricos
- normalización de current/raw
- unificación de datasets
- escritura final en Parquet

### Decisiones técnicas tomadas
Durante la implementación se tomaron las siguientes decisiones:
- usar una única instancia EC2 en lugar de EMR, para minimizar costo
- ejecutar Spark en modo local con `spark-submit`
- no usar `s3a://` en esta etapa, porque la instalación de Spark no traía por defecto los jars necesarios para `hadoop-aws`
- copiar datos desde S3 a la EC2 con AWS CLI, procesar localmente y luego volver a subir el resultado a S3

Esta estrategia fue suficiente para el volumen de datos del proyecto y permitió avanzar sin complejidad adicional innecesaria.

## 9. Inspección del raw actual proveniente de Airbyte
Luego de copiar a la EC2 los archivos actuales generados por Airbyte, se inspeccionó su estructura real. Esto confirmó que:
- los archivos actuales estaban comprimidos como `.jsonl.gz`
- el payload útil de OpenWeather se encontraba dentro del campo `_airbyte_data`
- `_airbyte_data` llegaba como `dict`
- dentro del payload estaban disponibles `lat`, `lon`, `timezone`, `timezone_offset` y el bloque `current`

Esto validó la lógica implementada para `normalize_current_data()` dentro del job PySpark.

## 10. Provisionamiento de EC2 y entorno de ejecución
Para ejecutar Spark se creó una instancia EC2 Linux con enfoque de bajo costo.

### Decisiones de infraestructura
- región: `us-east-1`
- sistema operativo: Amazon Linux 2023
- tipo de instancia: `t3.small`
- acceso por SSH restringido a la IP personal
- autenticación mediante key pair `.pem`

Se eligió `t3.small` como equilibrio razonable entre costo bajo y memoria disponible para correr Spark localmente.

**Captura:** instancia EC2 en estado running y operativa.

![Instancia EC2 en ejecución](./img/06_ec2_instance_running.png)

## 11. Instalación y validación de Java y Spark
Dentro de la EC2 se instaló:
- Java 17 Amazon Corretto
- Spark 3.5.8 prebuilt con Hadoop 3

Luego se configuraron variables de entorno para `JAVA_HOME`, `SPARK_HOME` y `PATH`, y se validó el entorno mediante:
- `java -version`
- `spark-submit --version`
- `pyspark --version`
- `python3 --version`

Con esto quedó listo el entorno mínimo para ejecutar el job Spark del proyecto.

**Captura:** validación de versiones de Java, Spark y Python en la EC2.

![Validación de Java, Spark y Python en EC2](./img/07_validacion_java_spark_versiones.png)

## 12. Acceso a S3 mediante IAM Role
Para evitar credenciales estáticas dentro de la instancia, se creó y adjuntó un IAM Role con permisos sobre el bucket del proyecto. La validación se realizó desde la propia EC2 usando `aws sts get-caller-identity` y comandos `aws s3 ls` sobre el bucket.

Este enfoque dejó el acceso alineado con buenas prácticas de seguridad, utilizando credenciales temporales administradas por AWS.

## 13. Estrategia de lectura y escritura sobre S3
Durante la ejecución se comprobó que Spark no traía por defecto los componentes necesarios para trabajar con `s3a://`. Por ello se definió una estrategia alternativa, más simple y adecuada para este avance:

1. copiar inputs desde S3 a la EC2 mediante AWS CLI
2. ejecutar Spark sobre rutas locales
3. escribir la salida localmente en Parquet
4. subir el resultado final a S3 mediante AWS CLI

Esta decisión evitó agregar configuración extra de jars y mantuvo el enfoque del avance en la transformación de datos, no en la administración avanzada de conectores.

## 14. Ejecución del job PySpark
Una vez validados los inputs y el entorno, se ejecutó el job con `spark-submit` en modo local utilizando como entradas:
- históricos locales copiados desde `raw/historicos/`
- archivos actuales copiados desde `raw/api/openweather/`
- catálogo estructurado `locations_catalog.csv`

La salida se escribió en una carpeta de prueba local:
- `/home/ec2-user/PI_M4/output/weather_unified/test_run_01`

La primera ejecución fue exitosa, generando el dataset final en Parquet.

## 15. Validaciones del resultado generado
Luego de ejecutar el job, se validó el contenido del Parquet usando `spark-sql`.

### Métricas principales obtenidas
- total de filas: `17570`
- registros `historical`: `17568`
- registros `current`: `2`

Esto mostró que el job estaba integrando correctamente:
- dos archivos históricos completos
- un snapshot actual por cada ubicación

### Ajuste fino realizado
En la primera validación se observó que los registros `current` quedaban con atributos del catálogo en `NULL`. La causa fue una diferencia mínima de precisión decimal entre las coordenadas del payload actual y las del catálogo.

Para resolverlo, se ajustó el join de `current` con el catálogo redondeando latitud y longitud a `4` decimales en lugar de `6`. Tras repetir la ejecución, los registros quedaron correctamente asociados:
- `PAT` → Patagonia, Argentina, Rio Negro
- `RIO` → Riohacha, Colombia, La Guajira

Este ajuste dejó completamente resuelta la unificación del dataset.

## 16. Carga de la salida a la capa processed
Una vez validado el resultado local, se cargó la salida a S3 en la ruta:
- `processed/weather_unified/test_run_01/`

Inicialmente también se subieron archivos auxiliares `.crc`, generados por Hadoop/Spark para control de integridad local. Luego fueron eliminados de S3 para dejar la carpeta de salida limpia y profesional, conservando únicamente:
- `_SUCCESS`
- archivos `part-....snappy.parquet`

**Captura:** validación final del dataset procesado en la consola de S3.

![Salida processed en S3 para weather_unified](./img/08_s3_processed_weather_unified_test_run_01.png)

## 17. Resultado del Avance 3
Como resultado de este avance, quedó implementado y validado un pipeline batch con PySpark que:
- lee históricos desde la capa raw
- lee datos actuales raw generados por Airbyte
- integra ambos tipos de fuente bajo un mismo esquema
- utiliza una fuente estructurada auxiliar para enriquecer ubicaciones
- escribe el dataset unificado en Parquet
- deja la salida publicada en la capa `processed` del bucket S3

El dataset final `weather_unified` quedó listo para ser utilizado en las etapas siguientes del proyecto.

## 18. Relación con el siguiente avance
En este Avance 3 se resolvió la transformación batch y la publicación en `processed`. La copia o promoción de datos hacia la capa `gold`, junto con la automatización mediante Airflow, corresponde al Avance 4, donde se deberá orquestar la ingesta batch y la ejecución de los jobs Spark.

## 19. Cierre operativo
Una vez finalizadas las pruebas y validaciones, la instancia EC2 fue detenida para evitar consumo innecesario y controlar el costo del proyecto.

## 20. Conclusión
El Avance 3 permitió completar exitosamente la etapa de procesamiento batch con PySpark del proyecto integrador. Se diseñó el esquema de salida, se inspeccionaron los datos reales, se implementó el job Spark, se resolvieron diferencias entre fuentes y se publicó la salida procesada en S3.

Con ello, el proyecto ya cuenta con datos históricos y actuales integrados en una misma estructura analítica, listos para ser orquestados con Airflow y promovidos hacia capas superiores en el siguiente avance.
