from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator


DEFAULT_ARGS = {
    "owner": "adrian_velazquez",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


REQUIRED_ENV_VARS = [
    "AWS_DEFAULT_REGION",
    "PI_BUCKET_NAME",
    "PI_RAW_HISTORICOS_S3",
    "PI_RAW_OPENWEATHER_CURRENT_S3",
    "PI_RAW_PATAGONIA_CURRENT_S3",
    "PI_PROCESSED_WEATHER_UNIFIED_S3",
    "PI_GOLD_ANALITICA_WEATHER_UNIFIED_S3",
    "PI_LOCAL_BASE_DIR",
    "PI_LOCAL_TMP_DIR",
    "PI_LOCAL_RAW_DIR",
    "PI_LOCAL_HISTORICOS_DIR",
    "PI_LOCAL_CURRENT_DIR",
    "PI_LOCAL_OUTPUT_DIR",
    "PI_LOCAL_SPARK_JOBS_DIR",
    "PI_LOCAL_LOCATIONS_CATALOG",
    "PI_SPARK_JOB_NAME",
]


def validate_required_env_vars() -> None:
    """
    Valida que existan las variables mínimas necesarias para la ejecución.
    Esta validación ocurre en runtime, no al momento de parsear el DAG.
    """
    print("Validando variables de entorno requeridas...")

    missing = [var for var in REQUIRED_ENV_VARS if not os.getenv(var)]

    if missing:
        raise ValueError(
            "Faltan variables de entorno requeridas para ejecutar el DAG: "
            + ", ".join(missing)
        )

    print("Todas las variables requeridas están presentes.")
    for var in REQUIRED_ENV_VARS:
        print(f"{var}={os.getenv(var)}")


with DAG(
    dag_id="weather_batch_orchestrator",
    description="Orquesta descarga desde S3, ejecución Spark local y publicación en processed y gold.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 3, 15),
    schedule=None,
    catchup=False,
    tags=["pi_m4", "weather", "batch", "airflow", "avance_4"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    validate_environment = PythonOperator(
        task_id="validate_environment",
        python_callable=validate_required_env_vars,
    )

    prepare_local_directories = BashOperator(
        task_id="prepare_local_directories",
        bash_command="""
        set -euo pipefail

        mkdir -p "$PI_LOCAL_BASE_DIR"
        mkdir -p "$PI_LOCAL_TMP_DIR"
        mkdir -p "$PI_LOCAL_RAW_DIR"
        mkdir -p "$PI_LOCAL_HISTORICOS_DIR"
        mkdir -p "$PI_LOCAL_CURRENT_DIR"
        mkdir -p "$PI_LOCAL_OUTPUT_DIR"

        echo "Estructura local preparada correctamente."
        echo "Base dir: $PI_LOCAL_BASE_DIR"
        echo "Tmp dir: $PI_LOCAL_TMP_DIR"
        echo "Raw dir: $PI_LOCAL_RAW_DIR"
        echo "Historicos dir: $PI_LOCAL_HISTORICOS_DIR"
        echo "Current dir: $PI_LOCAL_CURRENT_DIR"
        echo "Output dir: $PI_LOCAL_OUTPUT_DIR"
        """,
    )

    download_historicos = BashOperator(
        task_id="download_historicos",
        bash_command="""
        set -euo pipefail

        mkdir -p "$PI_LOCAL_HISTORICOS_DIR"

        aws s3 cp "$PI_RAW_HISTORICOS_S3" "$PI_LOCAL_HISTORICOS_DIR/" --recursive

        HIST_COUNT=$(find "$PI_LOCAL_HISTORICOS_DIR" -type f | wc -l)

        echo "Archivos históricos descargados: $HIST_COUNT"

        if [ "$HIST_COUNT" -eq 0 ]; then
            echo "No se descargaron archivos históricos."
            exit 1
        fi
        """,
    )

    download_raw_actual = BashOperator(
        task_id="download_raw_actual",
        bash_command="""
        set -euo pipefail

        mkdir -p "$PI_LOCAL_CURRENT_DIR/openweather"
        mkdir -p "$PI_LOCAL_CURRENT_DIR/patagonia"

        aws s3 cp "$PI_RAW_OPENWEATHER_CURRENT_S3" "$PI_LOCAL_CURRENT_DIR/openweather/" --recursive
        aws s3 cp "$PI_RAW_PATAGONIA_CURRENT_S3" "$PI_LOCAL_CURRENT_DIR/patagonia/" --recursive

        CURRENT_COUNT=$(find "$PI_LOCAL_CURRENT_DIR" -type f | wc -l)

        echo "Archivos raw actuales descargados: $CURRENT_COUNT"

        if [ "$CURRENT_COUNT" -eq 0 ]; then
            echo "No se descargaron archivos raw actuales."
            exit 1
        fi
        """,
    )

    run_spark_job = BashOperator(
        task_id="run_spark_job",
        bash_command="""
        set -euo pipefail

        export PATH="$PATH:$HOME/.local/bin"
        export SPARK_LOCAL_IP=127.0.0.1

        RUN_TS="{{ ts_nodash }}"
        RUN_OUTPUT_DIR="$PI_LOCAL_OUTPUT_DIR/weather_unified_${RUN_TS}"

        echo "Run timestamp: $RUN_TS"
        echo "Job Spark: $PI_LOCAL_SPARK_JOBS_DIR/$PI_SPARK_JOB_NAME"
        echo "Historicos dir: $PI_LOCAL_HISTORICOS_DIR"
        echo "Current dir: $PI_LOCAL_CURRENT_DIR"
        echo "Locations catalog: $PI_LOCAL_LOCATIONS_CATALOG"
        echo "Output dir: $RUN_OUTPUT_DIR"

        rm -rf "$RUN_OUTPUT_DIR"
        mkdir -p "$RUN_OUTPUT_DIR"

        spark-submit \
          --master local[*] \
          "$PI_LOCAL_SPARK_JOBS_DIR/$PI_SPARK_JOB_NAME" \
          --historical-input "$PI_LOCAL_HISTORICOS_DIR" \
          --current-input "$PI_LOCAL_CURRENT_DIR" \
          --reference-input "$PI_LOCAL_LOCATIONS_CATALOG" \
          --output "$RUN_OUTPUT_DIR"

        echo "Ejecución Spark finalizada correctamente."
        """,
    )

    validate_output = BashOperator(
        task_id="validate_output",
        bash_command="""
        set -euo pipefail

        RUN_TS="{{ ts_nodash }}"
        RUN_OUTPUT_DIR="$PI_LOCAL_OUTPUT_DIR/weather_unified_${RUN_TS}"

        echo "Validando salida local en: $RUN_OUTPUT_DIR"

        if [ ! -d "$RUN_OUTPUT_DIR" ]; then
            echo "La carpeta de salida no existe."
            exit 1
        fi

        SUCCESS_COUNT=$(find "$RUN_OUTPUT_DIR" -maxdepth 1 -name "_SUCCESS" | wc -l)
        PARQUET_COUNT=$(find "$RUN_OUTPUT_DIR" -maxdepth 1 -type f -name "part-*.parquet" | wc -l)

        echo "Archivos _SUCCESS encontrados: $SUCCESS_COUNT"
        echo "Archivos Parquet encontrados: $PARQUET_COUNT"

        if [ "$PARQUET_COUNT" -eq 0 ]; then
            echo "No se generaron archivos Parquet en la salida."
            exit 1
        fi

        echo "Salida local validada correctamente."
        """,
    )

    upload_processed = BashOperator(
        task_id="upload_processed",
        bash_command="""
        set -euo pipefail

        RUN_TS="{{ ts_nodash }}"
        RUN_OUTPUT_DIR="$PI_LOCAL_OUTPUT_DIR/weather_unified_${RUN_TS}"
        PROCESSED_RUN_S3="${PI_PROCESSED_WEATHER_UNIFIED_S3}${RUN_TS}/"

        echo "Subiendo salida local a processed..."
        echo "Origen local: $RUN_OUTPUT_DIR"
        echo "Destino S3: $PROCESSED_RUN_S3"

        if [ ! -d "$RUN_OUTPUT_DIR" ]; then
            echo "La carpeta de salida local no existe."
            exit 1
        fi

        aws s3 cp "$RUN_OUTPUT_DIR/" "$PROCESSED_RUN_S3" --recursive

        PROCESSED_COUNT=$(aws s3 ls "$PROCESSED_RUN_S3" --recursive | wc -l)

        echo "Objetos encontrados en processed: $PROCESSED_COUNT"

        if [ "$PROCESSED_COUNT" -eq 0 ]; then
            echo "No se encontraron archivos en processed luego de la carga."
            exit 1
        fi

        echo "Carga a processed finalizada correctamente."
        """,
    )

    promote_gold = BashOperator(
        task_id="promote_gold",
        bash_command="""
        set -euo pipefail

        RUN_TS="{{ ts_nodash }}"
        PROCESSED_RUN_S3="${PI_PROCESSED_WEATHER_UNIFIED_S3}${RUN_TS}/"
        GOLD_RUN_S3="${PI_GOLD_ANALITICA_WEATHER_UNIFIED_S3}${RUN_TS}/"

        echo "Promoviendo resultado desde processed hacia gold..."
        echo "Origen processed: $PROCESSED_RUN_S3"
        echo "Destino gold: $GOLD_RUN_S3"

        aws s3 cp "$PROCESSED_RUN_S3" "$GOLD_RUN_S3" --recursive

        GOLD_COUNT=$(aws s3 ls "$GOLD_RUN_S3" --recursive | wc -l)

        echo "Objetos encontrados en gold: $GOLD_COUNT"

        if [ "$GOLD_COUNT" -eq 0 ]; then
            echo "No se encontraron archivos en gold luego de la promoción."
            exit 1
        fi

        echo "Promoción a gold finalizada correctamente."
        """,
    )

    end = EmptyOperator(
        task_id="end"
    )

    (
        start
        >> validate_environment
        >> prepare_local_directories
        >> download_historicos
        >> download_raw_actual
        >> run_spark_job
        >> validate_output
        >> upload_processed
        >> promote_gold
        >> end
    )