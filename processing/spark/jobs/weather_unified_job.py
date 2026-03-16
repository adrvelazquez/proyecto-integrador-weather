from argparse import ArgumentParser

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T


def parse_args():
    parser = ArgumentParser(description="Job PySpark para unificar datos climáticos en formato Parquet.")

    parser.add_argument("--historical-input", required=True, help="Ruta de entrada para históricos JSON.")
    parser.add_argument("--current-input", required=True, help="Ruta de entrada para datos actuales/raw.")
    parser.add_argument("--reference-input", required=True, help="Ruta del catálogo CSV de ubicaciones.")
    parser.add_argument("--output", required=True, help="Ruta de salida en formato Parquet.")

    return parser.parse_args()


def create_spark_session(app_name: str = "weather-unified-job") -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(app_name)
        .getOrCreate()
    )
    return spark


def get_openweather_current_payload_schema() -> T.StructType:
    return T.StructType([
        T.StructField("lat", T.DoubleType(), True),
        T.StructField("lon", T.DoubleType(), True),
        T.StructField("timezone", T.StringType(), True),
        T.StructField("timezone_offset", T.IntegerType(), True),
        T.StructField(
            "current",
            T.StructType([
                T.StructField("dt", T.LongType(), True),
                T.StructField("sunrise", T.LongType(), True),
                T.StructField("sunset", T.LongType(), True),
                T.StructField("temp", T.DoubleType(), True),
                T.StructField("feels_like", T.DoubleType(), True),
                T.StructField("pressure", T.IntegerType(), True),
                T.StructField("humidity", T.IntegerType(), True),
                T.StructField("clouds", T.IntegerType(), True),
                T.StructField("wind_speed", T.DoubleType(), True),
                T.StructField("wind_deg", T.IntegerType(), True),
                T.StructField(
                    "weather",
                    T.ArrayType(
                        T.StructType([
                            T.StructField("main", T.StringType(), True),
                            T.StructField("description", T.StringType(), True)
                        ])
                    ),
                    True
                )
            ]),
            True
        )
    ])


def read_locations_catalog(spark: SparkSession, path: str) -> DataFrame:
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(path)
    )


def read_json_input(spark: SparkSession, path: str) -> DataFrame:
    return (
        spark.read
        .option("recursiveFileLookup", "true")
        .json(path)
    )


def normalize_historical_data(df_raw: DataFrame, df_locations: DataFrame) -> DataFrame:
    df_hist = (
        df_raw
        .withColumn("lat_join", F.round(F.col("lat").cast("double"), 6))
        .withColumn("lon_join", F.round(F.col("lon").cast("double"), 6))
        .withColumn("weather_0", F.element_at(F.col("weather"), 1))
    )

    df_locations_prepared = (
        df_locations
        .withColumn("lat_join", F.round(F.col("lat_ref").cast("double"), 4))
        .withColumn("lon_join", F.round(F.col("lon_ref").cast("double"), 4))
        .select(
            "location_id",
            "location_name",
            "region",
            "country",
            "timezone_name",
            "lat_join",
            "lon_join"
        )
    )

    df_joined = (
        df_hist.alias("h")
        .join(
            df_locations_prepared.alias("l"),
            on=["lat_join", "lon_join"],
            how="left"
        )
    )

    df_result = (
        df_joined
        .select(
            F.col("l.location_id").alias("location_id"),
            F.coalesce(F.col("l.location_name"), F.col("h.city_name")).alias("location_name"),
            F.col("l.region").alias("region"),
            F.col("l.country").alias("country"),
            F.col("h.lat").cast("double").alias("lat"),
            F.col("h.lon").cast("double").alias("lon"),
            F.col("l.timezone_name").alias("timezone_name"),
            F.to_timestamp(F.from_unixtime(F.col("h.dt"))).alias("observation_ts"),
            F.to_date(F.to_timestamp(F.from_unixtime(F.col("h.dt")))).alias("observation_date"),
            F.col("h.main.temp").cast("double").alias("temp_c"),
            F.col("h.main.feels_like").cast("double").alias("feels_like_c"),
            F.col("h.main.temp_min").cast("double").alias("temp_min_c"),
            F.col("h.main.temp_max").cast("double").alias("temp_max_c"),
            F.col("h.main.pressure").cast("int").alias("pressure_hpa"),
            F.col("h.main.humidity").cast("int").alias("humidity_pct"),
            F.col("h.wind.speed").cast("double").alias("wind_speed_ms"),
            F.col("h.wind.deg").cast("int").alias("wind_deg"),
            F.col("h.clouds.all").cast("int").alias("clouds_pct"),
            F.col("h.weather_0.main").alias("weather_main"),
            F.col("h.weather_0.description").alias("weather_description"),
            F.lit(None).cast("timestamp").alias("sunrise_ts"),
            F.lit(None).cast("timestamp").alias("sunset_ts"),
            F.lit("historical").alias("data_source")
        )
    )

    return df_result


def normalize_current_data(df_raw: DataFrame, df_locations: DataFrame) -> DataFrame:
    payload_schema = get_openweather_current_payload_schema()

    airbyte_field = next(
        (field for field in df_raw.schema.fields if field.name == "_airbyte_data"),
        None
    )

    if airbyte_field is not None and isinstance(airbyte_field.dataType, T.StringType):
        df_current_base = df_raw.withColumn(
            "payload",
            F.from_json(F.col("_airbyte_data"), payload_schema)
        )
    elif airbyte_field is not None:
        df_current_base = df_raw.withColumn("payload", F.col("_airbyte_data"))
    else:
        df_current_base = df_raw.withColumn(
            "payload",
            F.struct(*[F.col(c).alias(c) for c in df_raw.columns])
        )

    df_current = (
        df_current_base
        .withColumn("lat_join", F.round(F.col("payload.lat").cast("double"), 4))
        .withColumn("lon_join", F.round(F.col("payload.lon").cast("double"), 4))
        .withColumn("weather_0", F.element_at(F.col("payload.current.weather"), 1))
    )

    df_locations_prepared = (
        df_locations
        .withColumn("lat_join", F.round(F.col("lat_ref").cast("double"), 4))
        .withColumn("lon_join", F.round(F.col("lon_ref").cast("double"), 4))
        .select(
            "location_id",
            "location_name",
            "region",
            "country",
            "timezone_name",
            "lat_join",
            "lon_join"
        )
    )

    df_joined = (
        df_current.alias("c")
        .join(
            df_locations_prepared.alias("l"),
            on=["lat_join", "lon_join"],
            how="left"
        )
    )

    df_result = (
        df_joined
        .select(
            F.col("l.location_id").alias("location_id"),
            F.col("l.location_name").alias("location_name"),
            F.col("l.region").alias("region"),
            F.col("l.country").alias("country"),
            F.col("c.payload.lat").cast("double").alias("lat"),
            F.col("c.payload.lon").cast("double").alias("lon"),
            F.col("l.timezone_name").alias("timezone_name"),
            F.to_timestamp(F.from_unixtime(F.col("c.payload.current.dt"))).alias("observation_ts"),
            F.to_date(F.to_timestamp(F.from_unixtime(F.col("c.payload.current.dt")))).alias("observation_date"),
            F.col("c.payload.current.temp").cast("double").alias("temp_c"),
            F.col("c.payload.current.feels_like").cast("double").alias("feels_like_c"),
            F.lit(None).cast("double").alias("temp_min_c"),
            F.lit(None).cast("double").alias("temp_max_c"),
            F.col("c.payload.current.pressure").cast("int").alias("pressure_hpa"),
            F.col("c.payload.current.humidity").cast("int").alias("humidity_pct"),
            F.col("c.payload.current.wind_speed").cast("double").alias("wind_speed_ms"),
            F.col("c.payload.current.wind_deg").cast("int").alias("wind_deg"),
            F.col("c.payload.current.clouds").cast("int").alias("clouds_pct"),
            F.col("c.weather_0.main").alias("weather_main"),
            F.col("c.weather_0.description").alias("weather_description"),
            F.to_timestamp(F.from_unixtime(F.col("c.payload.current.sunrise"))).alias("sunrise_ts"),
            F.to_timestamp(F.from_unixtime(F.col("c.payload.current.sunset"))).alias("sunset_ts"),
            F.lit("current").alias("data_source")
        )
    )

    return df_result


def unify_weather_data(df_historical: DataFrame, df_current: DataFrame) -> DataFrame:
    return df_historical.unionByName(df_current, allowMissingColumns=True)


def write_output_parquet(df: DataFrame, output_path: str) -> None:
    (
        df.write
        .mode("overwrite")
        .parquet(output_path)
    )


def main():
    args = parse_args()

    spark = create_spark_session()

    try:
        print("Iniciando job PySpark weather_unified_job...")
        print(f"historical_input: {args.historical_input}")
        print(f"current_input: {args.current_input}")
        print(f"reference_input: {args.reference_input}")
        print(f"output: {args.output}")

        df_locations = read_locations_catalog(spark, args.reference_input)
        df_historical_raw = read_json_input(spark, args.historical_input)
        df_current_raw = read_json_input(spark, args.current_input)

        df_historical = normalize_historical_data(df_historical_raw, df_locations)
        df_current = normalize_current_data(df_current_raw, df_locations)

        df_unified = unify_weather_data(df_historical, df_current).withColumn(
            "ingestion_date",
            F.current_date()
        )

        write_output_parquet(df_unified, args.output)

        print("Job finalizado correctamente.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

