# Proyecto Integrador M4 - Pipeline batch climático en AWS

## Descripción general
Este proyecto implementa un **pipeline batch de datos climáticos** con foco en bajo costo, trazabilidad y reproducibilidad. El flujo integra datos históricos en JSON, datos actuales consumidos desde la API pública de **OpenWeather**, una fuente estructurada auxiliar de ubicaciones y un procesamiento batch con **PySpark**, todo orquestado con **Apache Airflow** y almacenado en un **Data Lake en AWS S3**.

El resultado principal del proyecto es el dataset unificado **`weather_unified`**, publicado en formato **Parquet** en las capas `processed` y `gold/analitica`, listo para análisis y visualización.

---

## Objetivo del proyecto
Diseñar e implementar una solución de ingeniería de datos que permita:

- organizar un Data Lake por capas en AWS S3
- ingerir datos climáticos históricos y actuales
- normalizar e integrar fuentes heterogéneas bajo un esquema común
- orquestar el flujo completo con Airflow
- publicar una salida analítica lista para consumo
- incorporar una validación básica de CI/CD con GitHub Actions

---

## Arquitectura funcional
El flujo final implementado sigue esta lógica:

1. **Datos históricos** en JSON cargados a `raw/historicos/`
2. **Datos actuales** desde OpenWeather ingeridos con Airbyte hacia `raw/api/openweather/`
3. **Catálogo estructurado de ubicaciones** para enriquecer y estandarizar atributos de negocio
4. **Job PySpark** para normalizar, integrar y generar `weather_unified`
5. **Airflow** para orquestar el pipeline batch de punta a punta
6. **S3** como almacenamiento en capas `raw`, `processed` y `gold`
7. **GitHub Actions** para validar automáticamente el DAG en cada `push`

---

## Stack tecnológico
- **AWS S3** para almacenamiento del Data Lake
- **AWS EC2** como entorno de ejecución económico
- **AWS Lake Formation** para gobernanza inicial del lake
- **OpenWeather One Call API 3.0** como fuente batch de clima actual
- **Airbyte Cloud** para la ingesta batch hacia S3 raw
- **Python** para utilidades, validaciones y automatización
- **PySpark** para transformación y unificación del dataset
- **Apache Airflow** para orquestación batch
- **Docker / Docker Compose** para desplegar Airflow
- **GitHub Actions** para CI/CD básico

---

## Capas del Data Lake
### `raw`
Contiene los datos originales sin transformar:
- históricos JSON
- current/raw provenientes de OpenWeather vía Airbyte

### `processed`
Contiene la salida integrada y transformada por el job Spark:
- `processed/weather_unified/<timestamp>/`

### `gold`
Contiene la salida curada lista para análisis:
- `gold/analitica/weather_unified/<timestamp>/`

> En este proyecto se publicó la tabla analítica base en `gold/analitica`. Las carpetas `gold/comparativas` y `gold/indicadores` quedaron reservadas para posibles productos derivados posteriores.

---

## Dataset principal: `weather_unified`
Se construyó una tabla unificada con granularidad de observación climática por ubicación y timestamp. El dataset integra:

- observaciones **históricas**
- observaciones **current** de OpenWeather
- atributos enriquecidos desde un catálogo estructurado de ubicaciones
- trazabilidad mediante `data_source`
- fecha de ingesta mediante `ingestion_date`

Algunas columnas relevantes del dataset:
- `location_id`
- `location_name`
- `region`
- `country`
- `timezone_name`
- `observation_datetime`
- variables meteorológicas principales
- `data_source`
- `ingestion_date`

Ubicaciones trabajadas en el proyecto:
- **RIO** → Riohacha, La Guajira, Colombia
- **PAT** → Patagonia, Río Negro, Argentina

---

## Resultado funcional alcanzado
El pipeline quedó operativo de extremo a extremo:

- lectura de históricos desde `raw/historicos/`
- lectura de current/raw desde `raw/api/openweather/`
- normalización y unificación con PySpark
- validación de la salida generada
- publicación en `processed`
- promoción a `gold/analitica`
- validación final del dataset sin nulos en campos de referencia

### Métricas finales validadas
- **17.570** filas totales
- **17.568** registros `historical`
- **2** registros `current`
- **0** nulos en campos de referencia (`location_id`, `region`, `country`, `timezone_name`)

---

## Orquestación con Airflow
El DAG principal del proyecto es:

- **`weather_batch_orchestrator`**

Tareas principales del DAG:
- `validate_environment`
- `prepare_local_directories`
- `download_historicos`
- `download_raw_actual`
- `run_spark_job`
- `validate_output`
- `upload_processed`
- `promote_gold`

El DAG fue desplegado en una instancia EC2 utilizando Docker, con una estrategia pensada para minimizar costo y complejidad, manteniendo Spark en modo local por el volumen acotado de datos.

---

## CI/CD básico con GitHub Actions
Como extra del proyecto se incorporó un flujo básico de integración continua con GitHub Actions.

Qué hace este workflow:
- se ejecuta en cada `push`
- instala Apache Airflow en el runner
- valida sintaxis Python
- intenta cargar los DAGs con `DagBag`
- falla si detecta errores de importación o problemas de carga del DAG

Archivo principal:
- `.github/workflows/airflow_ci.yml`

Script de validación:
- `ci/validate_airflow_dags.py`

---

## Estructura del repositorio
La estructura general del proyecto quedó organizada de forma modular para separar ingesta, procesamiento, orquestación, documentación y automatización.

```text
PI_M4/
├── .github/
│   └── workflows/
│       └── airflow_ci.yml
├── ci/
│   └── validate_airflow_dags.py
├── data/
│   └── reference/
│       └── locations_catalog.csv
├── docs/
│   ├── avance_1/
│   ├── avance_2/
│   ├── avance_3/
│   ├── avance_4/
│   └── ci/
│       ├── img/
│       └── documentacion_final_extra_cicd.md
├── ingestion/
│   └── airbyte/
│       └── openweather/
│           └── src_openweather_onecall.yaml
├── processing/
│   └── spark/
│       └── jobs/
│           └── weather_unified_job.py
├── scripts_airflow/
│   ├── config/
│   ├── dags/
│   │   └── weather_batch_orchestrator.py
│   ├── docker/
│   │   ├── Dockerfile
│   │   ├── docker-compose.yml
│   │   ├── .env.example
│   │   └── requirements.txt
│   ├── logs/
│   └── plugins/
├── keys/
├── .gitignore
└── README.md
```

> La carpeta `keys/` se usa sólo a nivel local. No deben subirse llaves `.pem`, archivos `.env` reales ni credenciales al repositorio.

---

## Cómo ejecutar el proyecto
## 1) Preparación
- crear y completar el archivo `.env` a partir de `.env.example`
- configurar credenciales AWS de forma segura
- verificar acceso al bucket S3 del proyecto

## 2) Ingesta batch actual
- configurar el conector personalizado de OpenWeather en Airbyte
- ejecutar syncs manuales para Riohacha y Patagonia
- validar escritura en `raw/api/openweather/`

## 3) Procesamiento batch
- disponer de históricos en `raw/historicos/`
- verificar `locations_catalog.csv`
- ejecutar el job Spark localmente o desde el entorno preparado en EC2

## 4) Orquestación batch
- levantar Airflow con Docker
- habilitar y ejecutar el DAG `weather_batch_orchestrator`
- validar publicación en `processed` y promoción a `gold`

## 5) CI/CD
- subir el repositorio a GitHub
- validar la ejecución automática del workflow `airflow-ci` en la pestaña **Actions**

---

## Buenas prácticas aplicadas
- enfoque de **bajo costo**: EC2 económica + Spark local + Airflow en Docker
- uso de **S3 por capas** para separar raw, processed y gold
- uso de **IAM Role** en EC2 para evitar credenciales estáticas
- uso de `.env.example` como template de configuración
- exclusión de archivos sensibles mediante `.gitignore`
- documentación por avance para dejar trazabilidad del proceso
- validación automática del DAG mediante CI

---

## Documentación complementaria
El proyecto incluye documentación específica de cada etapa en:

- `docs/avance_1/`
- `docs/avance_2/`
- `docs/avance_3/`
- `docs/avance_4/`
- `docs/ci/`

Estas carpetas reúnen la evidencia de implementación, decisiones técnicas, problemas encontrados y resolución de cada avance.

---

## Estado final del proyecto
Al cierre del proyecto quedó implementado:

- Data Lake base en AWS
- ingesta batch de datos actuales con Airbyte
- procesamiento batch con PySpark
- orquestación completa con Airflow
- publicación del dataset unificado en `processed` y `gold`
- validación básica de CI/CD con GitHub Actions

---

## Autor
Proyecto desarrollado por **Adrián Velázquez** como parte del **Proyecto Integrador M4**.
