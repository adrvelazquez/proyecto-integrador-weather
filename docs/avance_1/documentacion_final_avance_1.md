# Documentación final - Avance 1

## 1. Introducción
En este avance se diseñó e implementó la base de la arquitectura del proyecto integrador, construyendo la estructura inicial del Data Lake en AWS y definiendo los componentes principales del pipeline de datos.

## 2. Objetivo del Avance 1
Diseñar la arquitectura general del pipeline ETLT y dejar implementada la base técnica del Data Lake, incluyendo almacenamiento, organización por capas, carga de datos históricos y configuración inicial de gobernanza.

## 3. Alcance realizado
En este avance se realizó:
- creación de la estructura local del proyecto en Visual Studio Code
- definición de la arquitectura lógica del pipeline
- elaboración del diagrama de arquitectura
- creación del bucket S3
- creación de las capas raw, processed y gold
- carga de archivos históricos JSON
- registro del bucket en AWS Lake Formation
- configuración de permisos necesarios para el usuario técnico

## 4. Estructura local del proyecto
Se creó una estructura base de carpetas y archivos en Visual Studio Code para organizar scripts, documentación y datos históricos.

**Captura:** estructura de carpetas en VS Code.

![Estructura del proyecto en VS Code](./img/01_estructura_vscode.png)

## 5. Arquitectura propuesta
La arquitectura diseñada contempla:
- datos históricos en formato JSON
- datos climáticos diarios desde la API OpenWeather
- almacenamiento en AWS S3
- procesamiento con PySpark
- orquestación con Apache Airflow
- gobernanza con AWS Lake Formation
- control de acceso con IAM

**Captura:** diagrama de arquitectura.

![Diagrama de arquitectura del Avance 1](./img/02_diagrama_arquitectura.png)

## 6. Diseño del Data Lake
Se definió una estructura por capas:
- raw: almacenamiento de datos originales
- processed: datos transformados e integrados
- gold: datos curados listos para análisis
- logs y tmp como soporte técnico

Estructura implementada:
- raw/historicos/
- raw/api/
- processed/clima/
- processed/energia/
- processed/integrados/
- gold/comparativas/
- gold/indicadores/
- gold/analitica/
- logs/
- tmp/

**Captura:** bucket S3 con la estructura del lake.

![Estructura del Data Lake en S3](./img/03_bucket_s3.png)

## 7. Carga de datos históricos
Se cargaron al bucket S3 los siguientes archivos históricos:
- Riohacha_11_538415.json
- Patagonia_-41.json

Estos archivos fueron almacenados en la ruta:
- raw/historicos/

**Captura:** salida de terminal o consola S3 mostrando los JSON cargados.

![Archivos históricos cargados en raw/historicos](./img/04_json_historicos.png)

## 8. Gobernanza y seguridad
Se registró el bucket S3 en AWS Lake Formation para incorporarlo a la gobernanza del Data Lake.  
Además, se configuró el usuario técnico `airbnb-etl` con los permisos necesarios para operar sobre S3 y Lake Formation.

Policies asociadas:
- AmazonS3FullAccess
- AWSLakeFormationDataAdmin
- LakeFormationSLR

También se agregó el usuario `airbnb-etl` como Data lake administrator.

**Captura:** bucket registrado en Lake Formation.

![Bucket registrado en Lake Formation](./img/05_lakeformation_list_resources.png)

**Captura:** usuario IAM con las 3 policies.

![Policies del usuario airbnb-etl](./img/06_policies_airbnb_etl.png)

**Captura:** `airbnb-etl` como Data Lake Administrator.

![airbnb-etl como Data Lake Administrator](./img/07_data_lake_admin.png)

## 9. Resultado del Avance 1
Como resultado de este avance, quedó implementada la base técnica del proyecto:
- Data Lake creado en AWS
- capas definidas
- datos históricos cargados
- bucket registrado en Lake Formation
- gobernanza inicial configurada

Esto deja preparado el entorno para continuar en el siguiente avance con la ingesta desde la API meteorológica y el procesamiento posterior.

## 10. Conclusión
El Avance 1 permitió establecer una base sólida para el proyecto integrador, tanto a nivel de diseño como de implementación inicial. Se logró construir la estructura principal del Data Lake, cargar datos históricos y configurar la gobernanza mínima necesaria para continuar con las siguientes etapas del pipeline.
