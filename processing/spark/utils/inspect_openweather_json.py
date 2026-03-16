from pathlib import Path
import json
import sys


def sorted_keys(obj):
    return sorted(obj.keys()) if isinstance(obj, dict) else []


def print_record_details(record: dict, file_name: str, total_records: int) -> None:
    main = record.get("main", {})
    wind = record.get("wind", {})
    clouds = record.get("clouds", {})
    weather = record.get("weather", [])
    weather_0 = weather[0] if isinstance(weather, list) and len(weather) > 0 else {}
    rain = record.get("rain", {})
    snow = record.get("snow", {})

    print("=" * 80)
    print(f"Archivo: {file_name}")
    print("-" * 80)
    print(f"Tipo raíz          : list")
    print(f"Total registros    : {total_records}")
    print(f"Record keys        : {sorted_keys(record)}")
    print(f"main keys          : {sorted_keys(main)}")
    print(f"wind keys          : {sorted_keys(wind)}")
    print(f"clouds keys        : {sorted_keys(clouds)}")
    print(f"weather[0] keys    : {sorted_keys(weather_0)}")
    print(f"rain keys          : {sorted_keys(rain)}")
    print(f"snow keys          : {sorted_keys(snow)}")
    print("-" * 80)
    print("Valores de ejemplo (primer registro):")
    print(f"city_name          : {record.get('city_name')}")
    print(f"dt                 : {record.get('dt')}")
    print(f"dt_iso             : {record.get('dt_iso')}")
    print(f"timezone           : {record.get('timezone')}")
    print(f"lat                : {record.get('lat')}")
    print(f"lon                : {record.get('lon')}")
    print(f"main.temp          : {main.get('temp')}")
    print(f"main.feels_like    : {main.get('feels_like')}")
    print(f"main.temp_min      : {main.get('temp_min')}")
    print(f"main.temp_max      : {main.get('temp_max')}")
    print(f"main.pressure      : {main.get('pressure')}")
    print(f"main.humidity      : {main.get('humidity')}")
    print(f"wind.speed         : {wind.get('speed')}")
    print(f"wind.deg           : {wind.get('deg')}")
    print(f"clouds.all         : {clouds.get('all')}")
    print(f"weather[0].main    : {weather_0.get('main')}")
    print(f"weather[0].desc    : {weather_0.get('description')}")
    print(f"rain               : {rain}")
    print(f"snow               : {snow}")


def inspect_weather_file(file_path: str) -> None:
    path = Path(file_path)

    if not path.exists():
        print("=" * 80)
        print(f"Archivo no encontrado: {path}")
        return

    with path.open("r", encoding="utf-8") as f:
        data = json.load(f)

    if isinstance(data, list):
        total_records = len(data)
        first_record = data[0] if total_records > 0 and isinstance(data[0], dict) else {}
        print_record_details(first_record, path.name, total_records)

    elif isinstance(data, dict):
        print("=" * 80)
        print(f"Archivo: {path.name}")
        print("-" * 80)
        print("Tipo raíz          : dict")
        print(f"Top-level keys     : {sorted_keys(data)}")

    else:
        print("=" * 80)
        print(f"Archivo: {path.name}")
        print("-" * 80)
        print(f"Tipo no esperado: {type(data).__name__}")


def main():
    if len(sys.argv) < 2:
        print("Uso:")
        print("python inspect_openweather_json.py <archivo1.json> <archivo2.json> ...")
        sys.exit(1)

    for file_path in sys.argv[1:]:
        inspect_weather_file(file_path)


if __name__ == "__main__":
    main()
