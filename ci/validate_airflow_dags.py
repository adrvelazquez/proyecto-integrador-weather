from __future__ import annotations

import sys
from pathlib import Path
from airflow.models import DagBag

IGNORE_PARTS = {
    ".git",
    ".github",
    ".venv",
    "venv",
    "__pycache__",
    ".mypy_cache",
    ".pytest_cache",
    "site-packages",
    "node_modules",
}

DAG_MARKERS = (
    "with DAG(",
    "DAG(",
    "@dag",
)


def should_ignore(path: Path) -> bool:
    return any(part in IGNORE_PARTS for part in path.parts)


def discover_dag_files(base_dir: Path) -> list[Path]:
    candidates: list[Path] = []
    for py_file in base_dir.rglob("*.py"):
        if should_ignore(py_file):
            continue
        try:
            content = py_file.read_text(encoding="utf-8", errors="ignore")
        except Exception:
            continue
        if any(marker in content for marker in DAG_MARKERS):
            candidates.append(py_file)
    return sorted(candidates)


def main() -> int:
    repo_root = Path(".").resolve()
    dag_files = discover_dag_files(repo_root)

    if not dag_files:
        print("ERROR: No se encontró ningún archivo DAG para validar.")
        print("Sugerencia: revisa la ruta del DAG o el patrón de búsqueda del script.")
        return 1

    dag_dirs = sorted({str(path.parent) for path in dag_files})

    print("Archivos DAG detectados:")
    for file in dag_files:
        print(f" - {file.relative_to(repo_root)}")

    total_dags = 0
    import_errors: dict[str, str] = {}

    for dag_dir in dag_dirs:
        print(f"\nValidando DAGs en: {dag_dir}")
        dag_bag = DagBag(dag_folder=dag_dir, include_examples=False)
        total_dags += len(dag_bag.dags)

        if dag_bag.dags:
            print("DAG IDs detectados:")
            for dag_id in sorted(dag_bag.dags):
                print(f"   * {dag_id}")
        else:
            print("   (No se detectaron DAGs cargables en esta carpeta)")

        if dag_bag.import_errors:
            import_errors.update(dag_bag.import_errors)

    if import_errors:
        print("\nERROR: Se encontraron errores de importación en Airflow:")
        for file_path, error in import_errors.items():
            print(f"\n--- {file_path} ---")
            print(error)
        return 1

    if total_dags == 0:
        print("ERROR: Se analizaron archivos, pero Airflow no logró cargar ningún DAG.")
        return 1

    print(f"\nOK: Validación finalizada correctamente. DAGs cargados: {total_dags}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
