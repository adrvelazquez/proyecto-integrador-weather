# Decisión de ejecución EC2 - Avance 3

## Objetivo
Definir una estrategia de ejecución barata y suficiente para correr el job PySpark del proyecto integrador.

## Decisión recomendada
Usar una única instancia EC2 Linux pequeña, preferentemente `t3.small`.

## Justificación práctica
- Para este proyecto no hace falta EMR ni clúster distribuido.
- El volumen de datos es reducido.
- Spark puede correrse en una sola máquina.
- `t3.small` ofrece un punto medio razonable entre costo bajo y memoria más segura que una microinstancia.
- Si la cuenta AWS está bajo beneficios de free tier/créditos compatibles, esta opción puede seguir siendo muy conveniente.
- Si no, sigue siendo una opción de bajo costo para pruebas cortas.

## Alternativa de respaldo
Si fuera estrictamente necesario minimizar aún más costo, evaluar `t3.micro`, sabiendo que tiene menos memoria y puede quedar más ajustada para Spark.

## Recomendaciones de control de costo
- Levantar una sola instancia.
- Ejecutar el job.
- Validar el resultado.
- Detener o terminar la instancia apenas se termine de usar.
- Evitar dejar la instancia encendida sin uso.
- Usar almacenamiento mínimo necesario.

## Región sugerida
Usar una única región de trabajo de forma consistente, por ejemplo `us-east-1`, salvo que el proyecto ya tenga otra definida.

## Próximo objetivo
En el siguiente paso se preparará la guía de lanzamiento de la instancia EC2 y conexión por SSH.
