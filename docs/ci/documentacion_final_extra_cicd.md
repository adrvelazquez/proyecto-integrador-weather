# Documentación final - Extra CI/CD con GitHub Actions

## 1. Introducción
Como parte del extra del Proyecto Integrador M4, se implementó un flujo básico de CI/CD utilizando **GitHub Actions** en su plan gratuito. El objetivo fue automatizar la validación del DAG de Airflow cada vez que se realice un `push` al repositorio.

La solución se diseñó con foco en:
- **costo cero**
- **baja complejidad de implementación**
- **evidencia clara** para la entrega
- **compatibilidad** con el pipeline batch ya desarrollado en Airflow y PySpark

## 2. Objetivo del extra
Implementar una automatización sencilla y funcional que permita:
- detectar cambios subidos al repositorio
- ejecutar una validación automática del código Python
- verificar que el DAG de Airflow pueda cargarse sin errores de importación
- dejar trazabilidad visible en la pestaña **Actions** de GitHub

## 3. Alcance implementado
En este extra se preparó:
- la estructura `.github/workflows/` para alojar workflows de GitHub Actions
- un workflow llamado `airflow-ci`
- un script de validación `ci/validate_airflow_dags.py`
- la documentación específica del extra dentro de `docs/ci/`
- la configuración para ejecutar el flujo ante cada `push`
- una validación sintáctica general de archivos Python
- una validación específica de carga de DAGs mediante `DagBag` de Airflow

## 4. Decisión técnica tomada
Dado el tiempo disponible y el objetivo académico del extra, se eligió una implementación **simple, robusta y gratuita**:
- **GitHub Actions** como motor de automatización
- **runner hospedado por GitHub** (`ubuntu-latest`)
- instalación de **Apache Airflow** dentro del workflow sólo para validar el DAG
- validación del DAG a nivel repositorio, sin agregar despliegue remoto a EC2 en esta etapa

Además, el workflow fue alineado con la versión de Airflow utilizada en el proyecto, definida en el `Dockerfile` del entorno local/EC2.

Esta decisión permitió cumplir con el requisito de automatización continua sin agregar complejidad innecesaria ni exponer credenciales sensibles.

## 5. Estructura agregada al repositorio
Para implementar este extra se incorporaron al repositorio los siguientes elementos:

```text
.github/
└── workflows/
    └── airflow_ci.yml

ci/
└── validate_airflow_dags.py

docs/
└── ci/
    ├── img/
    └── documentacion_final_extra_cicd.md
```

## 6. Funcionamiento del workflow
El workflow realiza las siguientes etapas en cada `push`:

1. clona el repositorio en el runner de GitHub
2. configura Python 3.10
3. instala Apache Airflow con constraints oficiales
4. instala dependencias del proyecto si existe `scripts_airflow/requirements.txt`
5. ejecuta una validación sintáctica general de Python
6. ejecuta el script `validate_airflow_dags.py`
7. informa éxito o fallo en la pestaña **Actions**

## 7. Qué valida exactamente

### 7.1. Validación sintáctica general
Se utiliza `compileall` para detectar errores básicos de sintaxis en archivos `.py`.

### 7.2. Validación específica de Airflow
El script de validación busca archivos Python que aparenten contener DAGs y usa `DagBag` para intentar cargarlos. El flujo falla si ocurre cualquiera de estos casos:
- no se encuentra ningún archivo DAG
- Airflow no logra cargar ningún DAG
- existen errores de importación

De este modo, cada `push` deja una verificación automática de que el DAG sigue siendo cargable.

## 8. Incidencia detectada y corrección aplicada
Durante la implementación se produjo una **primera corrida fallida** del workflow. El fallo no estuvo originado por la advertencia de GitHub Actions sobre Node.js, sino por la instalación de dependencias del proyecto en el runner.

La causa real del error fue la dependencia **`awscli`**, que intentó construirse durante la etapa de instalación de `scripts_airflow/requirements.txt` y produjo un error de build en el entorno de CI.

### 8.1. Primera corrida fallida
En la primera ejecución, el workflow llegó a dispararse correctamente desde GitHub Actions, pero falló en el paso **"Instalar dependencias del proyecto si existen"**.

La revisión del log permitió identificar que el problema estaba asociado a la construcción de la librería `awscli`, una dependencia que no era necesaria para la validación puntual del DAG en CI.

![01 - Nuevas carpetas CI/CD en el repositorio](img/01_nuevas_carpetas_cicd_repo.png)

![02 - Primera corrida fallida del workflow](img/02_primera_corrida_fallida.png)

![03 - Detalle del error detectado en la primera corrida](img/03_detalles_error.png)

### 8.2. Corrección aplicada
Para resolverlo, se ajustó el workflow de GitHub Actions de modo que, durante la instalación de dependencias en CI, se excluyera `awscli` junto con `apache-airflow`.

Con este cambio:
- se evitó instalar una dependencia no necesaria para la validación del DAG
- se mantuvo el objetivo principal del workflow
- se estabilizó la ejecución del flujo en GitHub Actions

Esta corrección permitió conservar un enfoque simple, gratuito y alineado con el alcance académico del extra.

### 8.3. Segunda corrida exitosa
Luego de actualizar el archivo `airflow_ci.yml` y volver a hacer `push`, el workflow se ejecutó nuevamente y finalizó con estado exitoso.

Esto confirmó que:
- GitHub Actions quedó correctamente integrado al repositorio
- el workflow se dispara automáticamente ante cada `push`
- la validación sintáctica y la carga del DAG pueden ejecutarse de forma satisfactoria en CI

![04 - Segunda corrida exitosa del workflow](img/04_segunda_corrida_exitosa.png)

## 9. Beneficios obtenidos
La implementación aporta:
- **control automático de calidad mínima** antes de seguir modificando el proyecto
- **detección temprana** de errores de sintaxis o importación
- **trazabilidad** de cada validación en GitHub
- **evidencia concreta** del uso de CI/CD dentro del proyecto integrador
- **capacidad de diagnóstico y corrección** ante errores reales de integración continua

## 10. Validación esperada
Una vez subido el repositorio a GitHub y hecho el `push`, se observa:
- ejecución automática del workflow `airflow-ci`
- una primera corrida fallida que permitió detectar una dependencia problemática
- una segunda corrida exitosa luego de corregir el workflow
- detalle de logs y estados en la pestaña **Actions**

## 11. Resultado del extra
Queda implementado un flujo básico de CI/CD gratuito, reproducible y alineado con el proyecto, que valida automáticamente el DAG de Airflow en cada `push` realizado al repositorio.

Además, quedó documentado el ciclo completo de prueba, error, ajuste y validación exitosa, lo cual fortalece la evidencia técnica presentada.

## 12. Conclusión
Este extra fortalece la calidad técnica del proyecto porque incorpora una práctica moderna de ingeniería de datos: automatizar controles sobre el pipeline mediante integración continua.

Aunque se trata de una versión básica, resulta suficiente para demostrar:
- el uso de **GitHub Actions**
- la validación automatizada del DAG
- la trazabilidad del proceso de desarrollo
- la capacidad de resolver un error real surgido durante la implementación

En consecuencia, el extra no sólo quedó funcional, sino también correctamente documentado y respaldado con evidencia del proceso completo.
