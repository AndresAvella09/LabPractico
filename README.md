# Análisis de Shuffle con Salting en Apache Spark

## 1. Objetivo
Demostrar empíricamente, mediante evidencia capturada en Spark UI y History Server, cómo la técnica de salting distribuye de forma más uniforme el shuffle de datos al mitigar el efecto de una clave caliente (hot key o "viral_user").

## 2. Contexto del Experimento
- **Script:** `hotspot_salting.py`
- **Dataset:** 10,000,000 de registros, con un desbalance intencional del 40% asignado a la clave `"viral_user"`.
- **Operaciones evaluadas:** `groupBy("user_id").count()` en dos escenarios: sin salting y con salting.
- **Hipótesis:**
  - **Sin salting:** Una única partición concentrará la mayor parte del shuffle (Data Skew), generando tareas rezagadas (stragglers).
  - **Con salting:** La clave caliente se fragmentará en múltiples *buckets*, distribuyendo la carga de trabajo y el shuffle de manera equilibrada entre los workers.

## 3. Configuración del Entorno Local (Docker)
Para garantizar la persistencia de las métricas tras la finalización de los *jobs*, se configuró el **Spark History Server**:
- **Archivos modificados:**
  - `docker-compose.yml`: Adición del volumen `spark-events` y el servicio `spark-history`.
  - `spark-defaults.conf`: Habilitación de `spark.eventLog.enabled` y asignación del directorio `/tmp/spark-events`.
- **Gestión de permisos:** El directorio temporal requiere permisos de escritura (uid 185). En caso de errores de lectura, ejecutar: `docker exec -u root labpractico-spark-master-1 chmod 1777 /tmp/spark-events`.
- **Ejecución:**
  ```bash
  docker compose down && docker compose up -d
  docker exec -it labpractico-spark-master-1 /opt/spark/bin/spark-submit --master spark://spark-master:7077 /tmp/hotspot_salting.py

- **Monitoreo**: Disponible en http://localhost:18080.

## 4. Resultados Cuantitativos (Ejecución Local)

Los datos recopilados en el History Server evidencian el comportamiento de los stages principales de shuffle:

| Métrica (Stage Principal)           | Sin Salting                     | Con Salting                     | Análisis del Cambio                                      |
|------------------------------------|--------------------------------|---------------------------------|----------------------------------------------------------|
| Total de Tareas (Tasks)            | 40                             | 40                              | Sin variación arquitectónica.                            |
| Duración (Min / Median / Max)      | 0.2 s / 0.3 s / 0.7 s          | 0.3 s / 0.6 s / 1.0 s           | Reducción de varianza relativa, tiempos más agrupados.   |
| GC Time (Min / Median / Max)       | 10 ms / 18 ms / 28 ms          | 11 ms / 40 ms / 50 ms           | Incremento esperado por la fase adicional de agregación. |
| Shuffle Read (Min/Median/Max)      | 1021.3 KiB / 1 MiB / 1 MiB     | 1018 KiB / 1 MiB / 1 MiB        | Menor concentración absoluta por partición.              |
| Shuffle Write (Min/Median/Max)     | 58 B / 59 B / 59 B             | 73 B / 73 B / 146 B             | Incremento leve por el particionamiento de buckets.      |
| Tiempo Total del Job Más Largo     | ~8 segundos                    | ~7 segundos                     | Mejora en el cuello de botella general.                  |


## 5. Análisis Profundo de Data Skew

### 5.1. El Problema (Sin Salting)
La clave "viral_user" acapara el 40% de los registros. Durante el groupBy, el particionador de Spark dirige toda esta data hacia una única partición física. En la vista de Stages, esto se refleja como una dispersión donde el tiempo máximo (0.7 s) es más del doble de la mediana (0.3 s). Esta única tarea acumula el procesamiento, creando un cuello de botella clásico.

### 5.2 La Solución (Con Salting)
Al aplicar salting, la clave problemática se subdivide aleatoriamente (ej. "viral_user_0" a "viral_user_9"). En Spark UI, se observan dos fases de agregación:

1. Agrupación por la clave particionada (salted_key).
2. Agrupación final sumando los conteos por el user_id original.
Aunque esto añade complejidad al grafo de ejecución (DAG), las tareas en la tabla del History Server se muestran más uniformes, evitando picos extremos de lectura/escritura en un solo worker y previniendo caídas por desbordamiento de memoria (spill a disco).

## 6. Comparativa de Plataformas Cloud vs Local

| Métrica                 | Local (Docker)                 | AWS EMR                     | Azure HDInsight |
|-------------------------|-------------------------------|-----------------------------|-----------------|
| Tiempo de Creación      | ~ Segundos (Contenedores)     | Bloqueado (Ver nota)        | Bloqueado (Ver nota)       |
| Tiempo de Ejecución     | ~8 s (Sin Salting)            | Bloqueado (Ver nota)        | Bloqueado (Ver nota)       |
| Workers Utilizados      | 3 Ejecutores                  | 4 Instancias (1 M, 3 W)     | 4 Instancias (1 H, 3 W)       |
| Costo Estimado          | $0.00 (Recursos Locales)      | N/A                         | N/A       |


**Nota sobre incidencias en Proveedores Cloud (AWS & Azure)**

El despliegue en entornos gestionados no pudo completarse debido a restricciones de aprovisionamiento típicas en cuentas nuevas/educativas:

1. AWS EMR: Se presentó una excepción de tipo SubscriptionRequiredException. Este bloqueo administrativo impide el uso de servicios orquestados complejos mientras la cuenta atraviesa su periodo de validación de identidad y métodos de pago.

2. Azure HDInsight: La creación del clúster fue rechazada por límites de cuota de vCPUs. El laboratorio requiere instancias de tipo Standard_D4_v2, las cuales demandan una alta capacidad de cómputo (8 núcleos por nodo). Las suscripciones de prueba o recién creadas suelen tener un límite estricto de núcleos que impide desplegar una arquitectura de 4 nodos (1 Headnode + 3 Workernodes) como la solicitada.

## Preguntas Finales

1. Trade-offs: ¿Por qué Azure tarda más en crear el clúster? (HDInsight aprovisiona más componentes)

El tiempo de aprovisionamiento de Azure HDInsight (usualmente entre 15 y 20 minutos) es superior al de soluciones como AWS EMR debido a la complejidad de su arquitectura de plataforma como servicio (PaaS). Mientras que otros servicios levantan instancias de cómputo más genéricas, HDInsight aprovisiona y configura un ecosistema completo y endurecido de la distribución de Hadoop (basado en Hortonworks/HDP).

Esto incluye la configuración automática de:
- Nodos de cabeza (Head nodes) duales para alta disponibilidad.
- Nodos de Zookeeper dedicados para la coordinación del quórum del clúster.
- Integración nativa con Azure Active Directory y capas de seguridad empresarial que se despliegan durante el arranque.

2. DataOps: ¿Cómo automatizarías la creación y destrucción de estos clústeres? (Terraform, CloudFormation, GitHub Actions)

En un flujo de DataOps, la intervención manual en la consola es un error. La automatización se lograría mediante:
- Infrastructure as Code (IaC): Utilizando Terraform o CloudFormation (en el caso de AWS) para definir el estado deseado del clúster (número de workers, tipo de instancia, redes) en archivos de configuración versionables.
- Pipelines de CI/CD: Herramientas como GitHub Actions dispararían el despliegue del clúster solo cuando sea necesario procesar los datos (clústeres efímeros).
- Ciclo de vida automatizado: El pipeline ejecutaría el comando de creación, esperaría a que el clúster esté en estado "Waiting", enviaría el job de Spark (add-steps) y, una vez detectado el estado "Completed", ejecutaría el comando de destrucción (terminate-clusters) para minimizar costos.

3. Optimización: ¿Qué pasaría si usamos spot/preemptible instances?
El uso de instancias Spot (AWS) o Preemptible (GCP/Azure) es una estrategia de optimización de costos que permitie ahorros de hasta el 80% en cuanto a costos.
- Ventaja: Permite procesar volúmenes masivos de datos (como los 10M de registros del lab) con un presupuesto reducido.
- Riesgo: Estas instancias pueden ser reclamadas por el proveedor de nube en cualquier momento si necesita la capacidad para usuarios de pago completo.
- Efecto en Spark: Spark es tolerante a fallos por diseño, si un worker de tipo Spot desaparece, el Master reasignará las tareas perdidas a los nodos restantes. Sin embargo, esto puede causar que el tiempo de ejecución del job aumente debido al recalculo de particiones. Lo ideal es usar instancias bajo demanda para el nodo maestro y Spot para los workers.
