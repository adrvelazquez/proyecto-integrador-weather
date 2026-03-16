# Avance 2 - Notas de trabajo

## Alcance acordado
Para este avance se implementará únicamente la ingesta desde API pública meteorológica hacia S3 usando Airbyte.
La parte de PostgreSQL pública se omite por indicación del profesor.

## Fuente seleccionada
OpenWeather One Call API 3.0

## Flujo a implementar
OpenWeather -> Airbyte Cloud -> S3 -> raw/api/

## Frecuencia
Ejecución manual, una vez por día.

## Objetivo técnico
Dejar validada la conectividad, la extracción, la escritura en S3 raw y la trazabilidad básica de la ingesta.

## Nota técnica
Aunque la consigna menciona conector HTTP genérico, en la práctica actual de Airbyte se trabajará con Connector Builder / custom connector para APIs HTTP.

## Estado de suscripción
Se activó correctamente la suscripción a One Call API 3.0 en OpenWeather, configurando un límite máximo de 1.000 llamadas por día para evitar cargos.

## Validación de fuente
Se validó exitosamente el endpoint One Call API 3.0 desde PowerShell, obteniendo una respuesta JSON correcta para las coordenadas de Riohacha.

## Componentes implementados

### Destination
- Nombre: `dst_s3_raw_api_openweather`
- Bucket: `pi-m4-avelazquez`
- Bucket path: `raw/api/openweather`
- Región: `us-east-1`
- Formato de salida: `JSON Lines`
- Compresión: `GZIP`

### Source 1
- Nombre: `src_openweather_riohacha`
- Conector: `src_openweather_onecall`
- Latitud: `11.538415`
- Longitud: `-72.916784`
- Units: `metric`

### Source 2
- Nombre: `src_openweather_patagonia`
- Conector: `src_openweather_onecall`
- Latitud: `-41.810147`
- Longitud: `-68.906269`
- Units: `metric`

### Connection 1
- Nombre: `cn_openweather_riohacha_to_s3_raw`
- Schedule: `Manual`
- Stream generado: `onecall_current`

### Connection 2
- Nombre: `cn_openweather_patagonia_to_s3_raw`
- Schedule: `Manual`
- Stream prefix: `patagonia_`
- Stream generado: `patagonia_onecall_current`

### Rutas validadas en S3
- `raw/api/openweather/onecall_current/`
- `raw/api/openweather/patagonia_onecall_current/`

### Validación de archivos raw
Se comprobó que Airbyte almacenó los archivos en formato JSONL comprimido (`.jsonl.gz` o equivalente comprimido), incluyendo metadatos propios de Airbyte y el payload original de OpenWeather dentro del campo `_airbyte_data`.

### Observación técnica
Para la segunda conexión fue necesario usar `Stream prefix` porque Airbyte no permite que dos conexiones distintas escriban al mismo stream dentro del mismo destination.

### Respaldo técnico del conector
Se exportó la definición YAML del conector personalizado `src_openweather_onecall` y se verificó que no contiene secretos visibles.

## Validación operativa de las syncs

### Ejecución 1 - Riohacha
- Connection: `cn_openweather_riohacha_to_s3_raw`
- Estado: `Succeeded`
- Fecha/hora: `14 mar 2026, 12:47:08 p. m. ART`
- Stream: `onecall_current`
- Registros leídos/sincronizados: `1 loaded`
- Bytes procesados: `No visible en la captura`

### Ejecución 2 - Patagonia
- Connection: `cn_openweather_patagonia_to_s3_raw`
- Estado: `Succeeded`
- Fecha/hora: `14 mar 2026, 1:12:07 p. m. ART`
- Stream: `patagonia_onecall_current`
- Registros leídos/sincronizados: `1 loaded`
- Bytes procesados: `No visible en la captura`

### Observación
Se validó la integridad básica de la ingesta mediante el estado exitoso de las syncs, la carga de 1 registro por stream y la escritura efectiva de archivos en S3 raw.


