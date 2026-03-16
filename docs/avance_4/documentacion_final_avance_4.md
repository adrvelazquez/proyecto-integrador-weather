# Documentación final - Avance 4

## 1. Introducción
En este avance se implementó la orquestación batch del pipeline climático con **Apache Airflow** sobre una **instancia EC2**, integrando las etapas de preparación local, descarga de datos, ejecución del job PySpark, validación de la salida y promoción del resultado hacia las capas **processed** y **gold** del Data Lake en S3.

## 2. Objetivo del Avance 4
Dejar operativo un flujo batch completo, reproducible y orquestado, capaz de:
- preparar el entorno de ejecución
- descargar los insumos necesarios
- ejecutar el procesamiento con Spark
- validar la salida generada
- publicar el resultado en `processed`
- promoverlo a `gold`

## 3. Alcance realizado
En este avance se realizó:
- creación de la estructura local del Avance 4 en VS Code
- preparación de una instancia EC2 de bajo costo para correr Airflow y Spark localmente
- instalación y validación de Docker, Docker Compose y componentes auxiliares
- despliegue de Airflow con contenedores
- construcción y ajuste del DAG `weather_batch_orchestrator`
- integración del job PySpark desarrollado en el avance anterior
- corrección de rutas temporales, permisos y lectura de archivos comprimidos
- corrección del join entre históricos y catálogo de ubicaciones
- validación de la carga a `processed`
- promoción del resultado a `gold/analitica`
- validación final del contenido publicado en S3

## 4. Preparación local del avance
Se creó la estructura de carpetas del Avance 4 dentro del proyecto, manteniendo una organización clara para DAGs, scripts, documentación e imágenes.

**Captura:** creación de carpetas del avance.

![Creación de carpetas del Avance 4](./img/01_creacion_carpetas_vsc_avance_4.png)

**Captura:** árbol de carpetas del proyecto para este avance.

![Árbol de carpetas del Avance 4](./img/02_arbol_carpetas_vsc_avance_4.png)

## 5. Preparación del entorno en EC2
Se trabajó sobre una instancia EC2 para centralizar la ejecución del pipeline. El enfoque elegido fue **minimizar costo y complejidad**, evitando servicios administrados más caros para este volumen de datos.

Sobre la instancia se validó la instalación de dependencias necesarias para levantar Airflow con Docker y ejecutar Spark desde el propio host/entorno local.

**Captura:** validación sintáctica inicial del DAG.

![Validación sintáctica del DAG](./img/03_validacion_sintaxis_dag_avance_4.png)

**Captura:** servicios de Airflow levantados correctamente.

![Servicios Airflow levantados](./img/18_servicios_airflow_levantados_avance_4.png)

## 6. Despliegue de Airflow y visibilidad del DAG
Una vez levantados los contenedores, se verificó la interfaz web de Airflow y la correcta detección del DAG `weather_batch_orchestrator`.

El DAG quedó estructurado con las siguientes tareas principales:
- `validate_environment`
- `prepare_local_directories`
- `download_historicos`
- `download_raw_actual`
- `run_spark_job`
- `validate_output`
- `upload_processed`
- `promote_gold`

**Captura:** DAG visible en la UI de Airflow.

![DAG visible en Airflow](./img/21_ui_airflow_dag_visible_ok_avance_4.png)

**Captura:** primera ejecución manual del DAG.

![Primera ejecución manual del DAG](./img/22_primera_ejecucion_manual_dag_avance_4.png)

## 7. Problemas principales encontrados y cómo se resolvieron
Durante la implementación no alcanzó con “levantar Airflow”; fue necesario ajustar varios puntos para que el pipeline funcionara de punta a punta. A continuación se resumen los más importantes.

### 7.1. Rutas temporales y consistencia entre host y contenedores
Uno de los primeros problemas fue que algunas tareas no encontraban correctamente los directorios temporales esperados para descargar insumos o validar salidas. Se corrigieron las rutas para trabajar de manera consistente con `/tmp/pi_m4/...` y se verificó que el scheduler utilizara esos paths.

**Captura:** ajuste de rutas temporales.

![Ajuste de rutas temporales](./img/27_ajuste_rutas_tmp_pi_m4_avance_4.png)

**Captura:** rutas temporales aplicadas en el scheduler.

![Rutas tmp aplicadas en el scheduler](./img/28_rutas_tmp_aplicadas_en_scheduler_avance_4.png)

### 7.2. Permisos sobre el catálogo de ubicaciones
El contenedor de Airflow no podía leer inicialmente el archivo `locations_catalog.csv` por un problema de permisos en `/opt/pi_m4/data/reference`. Se ajustaron grupo y permisos de directorios/archivos para que el scheduler pudiera acceder al catálogo sin errores.

### 7.3. Lectura del raw actual generado por Airbyte
El job PySpark falló al leer los archivos actuales porque los datos venían en archivos comprimidos `.jsonl.gz` dentro de subcarpetas. La solución fue habilitar lectura recursiva de archivos en la función de lectura JSON del job.

**Captura:** actualización del job Spark en EC2 con el ajuste correspondiente.

![Job Spark actualizado en EC2](./img/36_job_spark_actualizado_en_ec2_avance_4.png)

### 7.4. Join de históricos contra el catálogo de ubicaciones
Cuando el DAG ya lograba procesar, se detectó un problema más sutil: los registros **históricos** quedaban con campos de referencia en `NULL` (`location_id`, `region`, `country`, `timezone_name`).

La causa fue una diferencia de precisión decimal entre las coordenadas de los históricos y las coordenadas del catálogo. En históricos se estaba redondeando a 6 decimales, mientras que el catálogo se preparaba a 4. Esto impedía el match en el join.

Se corrigió el join redondeando también los históricos a **4 decimales**, alineando ambos lados.

**Captura:** detección de la causa del problema en el join.

![Detección de causa del join de históricos](./img/41_deteccion_causa_join_historicos_vs_catalogo_avance_4.png)

**Captura:** corrección del join de históricos a 4 decimales.

![Corrección de precisión del join histórico](./img/42_fix_precision_join_historicos_avance_4.png)

### 7.5. Validación de salida y sincronización del run timestamp
Otro problema importante fue que las tareas downstream (`validate_output`, `upload_processed`, `promote_gold`) intentaban reconstruir rutas con timestamps que no siempre coincidían con la carpeta realmente generada por `run_spark_job`.

Se corrigió esta lógica para que las tareas posteriores localizaran la carpeta válida más reciente en vez de depender de un timestamp mal resuelto por plantilla.

**Captura:** validación de output corregida y en estado exitoso.

![Validate output corregido](./img/48_validate_output_corregido_en_verde_avance_4.png)

### 7.6. Promoción a gold y exclusión de carpetas no válidas
En la promoción a `gold` apareció otro detalle: la lógica que buscaba la última carpeta en `processed` podía tomar un directorio histórico de prueba como `test_run_01`. Se corrigió el filtro para considerar únicamente carpetas con formato timestamp real (`YYYYMMDDTHHMMSS`).

Con esto, la promoción hacia `gold` quedó alineada con la corrida batch efectiva del DAG.

## 8. Resultado funcional del pipeline
Una vez resueltos los problemas anteriores, el flujo quedó operativo de extremo a extremo:
- descarga de históricos desde S3
- descarga del raw actual
- ejecución del job PySpark
- validación de la salida local
- carga a `processed`
- promoción a `gold`
- finalización exitosa del DAG

**Captura:** `upload_processed` ejecutado correctamente.

![Upload a processed exitoso](./img/50_upload_processed_exitoso_avance_4.png)

**Captura:** `promote_gold` ejecutado correctamente.

![Promote gold exitoso](./img/52_promote_gold_exitoso_avance_4.png)

**Captura:** DAG completo finalizado en estado exitoso.

![DAG completo exitoso](./img/54_dag_completo_exitoso_post_fix_promote_gold_avance_4.png)

## 9. Validaciones finales realizadas
Una vez completada la ejecución, se verificó que la última carpeta generada en `processed` coincidiera exactamente con la última carpeta promovida en `gold`.

Resultado validado:
- última carpeta en `processed`: `20260316T032742`
- última carpeta en `gold`: `20260316T032742`
- estado: **coinciden correctamente**

Además, se validó el contenido del parquet final descargándolo desde `gold` y leyéndolo con Spark.

### Métricas finales del dataset publicado
- total de filas: **17.570**
- registros `historical`: **17.568**
- registros `current`: **2**
- nulos en campos de referencia (`location_id`, `region`, `country`, `timezone_name`): **0**

Esto confirmó que el problema de enriquecimiento de históricos quedó resuelto y que el dataset final publicado en `gold` ya está listo para análisis.

**Captura:** validación de que `processed` y `gold` comparten el mismo timestamp final.

![Validación processed vs gold](./img/55_validacion_processed_vs_gold_timestamp_final_avance_4.png)

**Captura:** validación del contenido final en `gold`, sin nulos en campos de referencia.

![Validación final del contenido en gold](./img/56_validacion_contenido_final_gold_sin_nulos_avance_4.png)

## 10. Decisiones técnicas relevantes
Durante el Avance 4 se tomaron las siguientes decisiones:
- usar **EC2 + Docker + Airflow** en lugar de alternativas más costosas, por una cuestión de presupuesto y alcance académico
- mantener la ejecución de Spark en modo **local** por el volumen acotado de datos
- usar S3 como almacenamiento principal y staging local temporal para procesamiento
- publicar este dataset unificado en `gold/analitica`, porque su salida es una tabla consolidada lista para análisis

### Sobre las carpetas `gold/comparativas` y `gold/indicadores`
En este avance no se cargaron datos en esas carpetas porque todavía no se construyeron datasets derivados específicos para comparativas o indicadores. Lo implementado fue la **tabla base analítica unificada** en `gold/analitica/weather_unified/`, que luego podrá alimentar visualizaciones, métricas y preguntas de negocio.

## 11. Resultado del Avance 4
Como resultado de este avance quedó implementado un pipeline batch orquestado que:
- se ejecuta desde Airflow
- integra históricos y datos actuales
- corre un job PySpark automatizado
- valida la salida
- publica en `processed`
- promueve a `gold`
- deja el dataset final correctamente enriquecido y sin nulos de referencia

## 12. Conclusión
El Avance 4 permitió cerrar la parte más compleja del pipeline batch: la **orquestación completa**. Más allá de la instalación inicial, hubo que resolver problemas reales de operación, permisos, lectura de archivos, joins y sincronización entre tareas.

El resultado final fue satisfactorio: el DAG quedó exitoso, el parquet final fue publicado en S3 y el dataset `weather_unified` quedó listo para ser consumido en la etapa de análisis y visualización.
