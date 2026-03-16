# Avance 1 - Diseño de la arquitectura

## 1. Objetivo del avance
Diseñar la arquitectura general del pipeline ETLT sobre AWS, definiendo:
- la estructura del Data Lake
- las capas de almacenamiento
- las fuentes de datos
- el stack tecnológico
- los criterios de seguridad y gobernanza

## 2. Objetivo del proyecto
Construir un pipeline de datos end-to-end sobre un Data Lake en la nube, que permita integrar datos de distintas fuentes, procesarlos y disponibilizarlos para responder preguntas de negocio.

## 3. Preguntas de negocio a responder
- Comparar las condiciones climáticas y el potencial energético entre Riohacha y Patagonia.
- Analizar variables meteorológicas relevantes para potencial solar y eólico.
- Comparar datos históricos con datos observados más recientes.
- Identificar períodos o días de mayor y menor potencial energético.

## 4. Fuentes de datos identificadas
### 4.1 Datos históricos JSON
- Riohacha_11_538415.json
- Patagonia_-41.json

### 4.2 API pública
- API meteorológica pública para ingesta batch de datos climáticos.
- Esta fuente será integrada en Avance 2 mediante Airbyte HTTP API Source.
- Su función será complementar los datos históricos con datos actualizados día a día.

## 5. Arquitectura lógica propuesta
### 5.1 Capa raw
Propósito:
- almacenar los datos tal como llegan desde las fuentes
- preservar trazabilidad
- evitar transformación temprana
- permitir reprocesos

### 5.2 Capa processed
Propósito:
- limpiar, normalizar y transformar datos
- combinar datos históricos con datos más recientes provenientes de la API
- dejar datasets listos para reglas analíticas

### 5.3 Capa gold
Propósito:
- publicar datasets curados
- dejar información lista para responder preguntas de negocio
- facilitar consumo por analistas o herramientas de visualización

## 6. Estructura propuesta del Data Lake
~~~text
s3://NOMBRE_DEL_BUCKET/
├── raw/
│   ├── historicos/
│   └── api/
├── processed/
│   ├── clima/
│   ├── energia/
│   └── integrados/
├── gold/
│   ├── comparativas/
│   ├── indicadores/
│   └── analitica/
├── logs/
└── tmp/
~~~

## 7. Stack tecnológico propuesto
- AWS S3 como almacenamiento del Data Lake
- AWS Lake Formation para gobernanza y permisos
- AWS IAM para control de accesos
- Airbyte Cloud para ingesta batch desde API
- Apache Spark con PySpark para procesamiento
- Apache Airflow para orquestación
- GitHub Actions para automatización CI/CD
- Apache Kafka y Spark Structured Streaming para la etapa streaming posterior

## 8. Justificación inicial del stack
### S3
- económico
- escalable
- compatible con el resto del ecosistema

### Lake Formation
- facilita gobernanza
- centraliza permisos sobre datos del lake

### Airbyte
- acelera la ingesta sin desarrollar conectores desde cero
- útil para integrar la API meteorológica al Data Lake

### Spark
- adecuado para procesar grandes volúmenes y transformar múltiples fuentes

### Airflow
- permite orquestar tareas, dependencias, reintentos y logs

## 9. Criterios de diseño
- priorizar herramientas compatibles con Free Tier o de bajo costo
- mantener separación clara por capas
- preservar datos originales
- facilitar trazabilidad y reprocesamiento
- diseñar pensando en la capa gold final

## 10. Seguridad y gobernanza
- acceso a S3 controlado mediante IAM
- permisos y catalogación gestionados con Lake Formation
- principio de mínimo privilegio
- separación entre almacenamiento, procesamiento y consumo

## 11. Diagrama de arquitectura
Pendiente de elaboración en Draw.io.

## 12. Observaciones
Este documento funciona como base para crear:
- el diagrama del pipeline
- el bucket S3
- la estructura de carpetas del Data Lake
- la documentación final del avance

La solución del proyecto se enfocará en integrar:
- datos históricos en formato JSON
- datos climáticos actualizados obtenidos desde la API meteorológica
