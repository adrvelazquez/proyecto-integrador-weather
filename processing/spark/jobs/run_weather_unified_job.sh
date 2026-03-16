#!/bin/bash
set -euo pipefail

PROJECT_DIR="$HOME/PI_M4"
JOB_PATH="$PROJECT_DIR/processing/spark/jobs/weather_unified_job.py"

HISTORICAL_INPUT="s3a://NOMBRE-DEL-BUCKET/raw/historical/openweather/"
CURRENT_INPUT="s3a://NOMBRE-DEL-BUCKET/raw/api/openweather/"
REFERENCE_INPUT="$PROJECT_DIR/data/reference/locations_catalog.csv"
OUTPUT_PATH="s3a://NOMBRE-DEL-BUCKET/processed/weather_unified/"

spark-submit \
  --master local[*] \
  "$JOB_PATH" \
  --historical-input "$HISTORICAL_INPUT" \
  --current-input "$CURRENT_INPUT" \
  --reference-input "$REFERENCE_INPUT" \
  --output "$OUTPUT_PATH"
