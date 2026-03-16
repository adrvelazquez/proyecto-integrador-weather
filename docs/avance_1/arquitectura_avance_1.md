# Diagrama de arquitectura - Avance 1

~~~mermaid
flowchart TD

    %% =========================
    %% FUENTES
    %% =========================
    HIST["Históricos JSON<br/>Riohacha y Patagonia"]
    API["OpenWeather API<br/>datos climáticos diarios"]

    %% =========================
    %% INGESTA
    %% =========================
    MANUAL["Carga inicial manual<br/>históricos JSON"]
    AIRBYTE["Airbyte Cloud<br/>ingesta batch API"]
    AIRFLOW["Apache Airflow<br/>orquestación"]

    %% =========================
    %% DATA LAKE Y PROCESAMIENTO
    %% =========================
    RAW["S3 raw<br/>historicos / api"]
    SPARK["PySpark<br/>limpieza, normalización e integración"]
    PROC["S3 processed<br/>clima / energia / integrados"]
    GOLD["S3 gold<br/>comparativas / indicadores / analitica"]
    LOGS["S3 logs / tmp"]

    %% =========================
    %% CONSUMO
    %% =========================
    ANALISIS["Datasets analíticos<br/>para responder preguntas de negocio"]

    %% =========================
    %% GOBERNANZA
    %% =========================
    GOV["Gobernanza y seguridad<br/>AWS IAM + AWS Lake Formation"]

    %% =========================
    %% FLUJO PRINCIPAL
    %% =========================
    HIST --> MANUAL
    API --> AIRBYTE

    MANUAL --> RAW
    AIRBYTE --> RAW

    RAW --> SPARK
    SPARK --> PROC
    PROC --> GOLD
    GOLD --> ANALISIS

    RAW --> LOGS
    PROC --> LOGS

    AIRFLOW -. orquesta .-> AIRBYTE
    AIRFLOW -. orquesta .-> SPARK

    GOV -. aplica sobre .-> RAW
    GOV -. aplica sobre .-> PROC
    GOV -. aplica sobre .-> GOLD

~~~
