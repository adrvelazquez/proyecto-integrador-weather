import gzip
import json
import sys
from pathlib import Path


def sorted_keys(obj):
    return sorted(obj.keys()) if isinstance(obj, dict) else []


def inspect_file(file_path: str) -> None:
    path = Path(file_path)

    if not path.exists():
        print("=" * 80)
        print(f"Archivo no encontrado: {path}")
        return

    with gzip.open(path, "rt", encoding="utf-8") as f:
        first_line = f.readline().strip()

    if not first_line:
        print("=" * 80)
        print(f"Archivo vacío: {path.name}")
        return

    record = json.loads(first_line)

    airbyte_data = record.get("_airbyte_data")
    airbyte_type = type(airbyte_data).__name__

    if isinstance(airbyte_data, str):
        try:
            payload = json.loads(airbyte_data)
        except json.JSONDecodeError:
            payload = None
    elif isinstance(airbyte_data, dict):
        payload = airbyte_data
    else:
        payload = None

    current = payload.get("current", {}) if isinstance(payload, dict) else {}
    weather = current.get("weather", []) if isinstance(current, dict) else []
    weather_0 = weather[0] if isinstance(weather, list) and len(weather) > 0 else {}

    print("=" * 80)
    print(f"Archivo                 : {path.name}")
    print("-" * 80)
    print(f"Root keys               : {sorted_keys(record)}")
    print(f"_airbyte_data type      : {airbyte_type}")

    if isinstance(payload, dict):
        print(f"payload keys            : {sorted_keys(payload)}")
        print(f"current keys            : {sorted_keys(current)}")
        print(f"weather[0] keys         : {sorted_keys(weather_0)}")
        print("-" * 80)
        print("Valores de ejemplo:")
        print(f"payload.lat             : {payload.get('lat')}")
        print(f"payload.lon             : {payload.get('lon')}")
        print(f"payload.timezone        : {payload.get('timezone')}")
        print(f"payload.timezone_offset : {payload.get('timezone_offset')}")
        print(f"current.dt              : {current.get('dt')}")
        print(f"current.sunrise         : {current.get('sunrise')}")
        print(f"current.sunset          : {current.get('sunset')}")
        print(f"current.temp            : {current.get('temp')}")
        print(f"current.feels_like      : {current.get('feels_like')}")
        print(f"current.pressure        : {current.get('pressure')}")
        print(f"current.humidity        : {current.get('humidity')}")
        print(f"current.clouds          : {current.get('clouds')}")
        print(f"current.wind_speed      : {current.get('wind_speed')}")
        print(f"current.wind_deg        : {current.get('wind_deg')}")
        print(f"weather[0].main         : {weather_0.get('main')}")
        print(f"weather[0].description  : {weather_0.get('description')}")
    else:
        print("No se pudo interpretar _airbyte_data como payload JSON utilizable.")


def main():
    if len(sys.argv) < 2:
        print("Uso:")
        print("python3 inspect_airbyte_current_jsonl.py <archivo1.jsonl.gz> <archivo2.jsonl.gz> ...")
        sys.exit(1)

    for file_path in sys.argv[1:]:
        inspect_file(file_path)


if __name__ == "__main__":
    main()
