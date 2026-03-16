# Evidencia técnica - Avance 1

## 1. Bucket S3 creado
- Bucket: pi-m4-avelazquez
- Región: us-east-1

## 2. Estructura del Data Lake
- raw/
- raw/historicos/
- raw/api/
- processed/
- processed/clima/
- processed/energia/
- processed/integrados/
- gold/
- gold/comparativas/
- gold/indicadores/
- gold/analitica/
- logs/
- tmp/

## 3. Archivos históricos cargados
- raw/historicos/Riohacha_11_538415.json
- raw/historicos/Patagonia_-41.json

## 4. Gobernanza
- Bucket registrado en AWS Lake Formation
- ResourceArn: arn:aws:s3:::pi-m4-avelazquez
- RoleArn: arn:aws:iam::195216432570:role/aws-service-role/lakeformation.amazonaws.com/AWSServiceRoleForLakeFormationDataAccess

## 5. Usuario técnico utilizado
- Usuario IAM: airbnb-etl

## 6. Policies asociadas al usuario
- AmazonS3FullAccess
- AWSLakeFormationDataAdmin
- LakeFormationSLR

## 7. Estado del avance
Avance 1 implementado a nivel técnico base:
- Data Lake inicial creado
- capas definidas
- históricos cargados
- bucket registrado en Lake Formation
