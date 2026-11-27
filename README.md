# ms-digitalfix-kafkaadmin

**Proyecto:** DigitalFix - Gestion de ordenes de trabajo para una red de 20 empresas de mantenimiento electrico
**Componente:** Microservicio administrador de Kafka
**Asignatura:** DSY1107 Desarrollo Cloud Native I - Duoc UC

## Descripcion

Administra el cluster de Kafka por API REST: **crear, listar, describir, modificar
y borrar topicos y sus configuraciones**, aumentar particiones e **inspeccionar
consumer groups** (miembros, offsets confirmados y lag). Toda la operacion pasa por
servicios dedicados (`TopicoService`, `GrupoConsumidoresService`, `ClusterService`)
que usan el `AdminClient` de Kafka; los controladores no conocen la libreria.

Solo es alcanzable desde la red interna. Desde el navegador se llega por el BFF
(`/api/admin/kafka/**`, rol ADMIN).

## API

### Topicos

| Metodo | Ruta | Descripcion |
|---|---|---|
| GET | `/topics?internos=false` | Topicos con particiones, replicas, mensajes que conservan, si estan protegidos y si hay replicas fuera de sincronia |
| GET | `/topics/{nombre}` | Particiones (lider, replicas, ISR, offsets de inicio y fin), configuracion efectiva y consumer groups que lo leen |
| POST | `/topics` | Crea un topico: `{"nombre", "particiones", "replicas", "configuraciones": {...}}` |
| PUT | `/topics/{nombre}/config` | `{"fijar": {"retention.ms": "259200000"}, "restablecer": ["segment.ms"]}` |
| PUT | `/topics/{nombre}/partitions` | `{"total": 6}`; Kafka solo permite aumentar |
| DELETE | `/topics/{nombre}?confirmar={nombre}` | Borra; hay que repetir el nombre. Los topicos de la solucion y los internos no se borran (403) |

Configuraciones que se aceptan (`kafkaadmin.configuraciones-permitidas`):
`cleanup.policy`, `retention.ms`, `retention.bytes`, `min.insync.replicas`,
`segment.ms`, `segment.bytes`, `max.message.bytes`, `compression.type`,
`delete.retention.ms`, `min.compaction.lag.ms`, `max.compaction.lag.ms` y
`min.cleanable.dirty.ratio`. Antes de llamar a Kafka se revisa que no haya mas
replicas que brokers, que `min.insync.replicas` no supere las replicas, que
`cleanup.policy` sea `delete`, `compact` o `compact,delete` y que los numeros lo sean.

### Consumer groups

| Metodo | Ruta | Descripcion |
|---|---|---|
| GET | `/consumer-groups` | Grupos y su estado (STABLE, EMPTY, PREPARING_REBALANCE...) |
| GET | `/consumer-groups/{grupo}` | Miembros con sus particiones, offset confirmado, offset final y **lag** por particion, por topico y total |
| POST | `/consumer-groups/{grupo}/offsets` | `{"topico", "hacia": "INICIO" \| "FIN"}`: reprocesar todo o saltar lo pendiente. Solo con el grupo detenido (409 si tiene consumidores) |

### Cluster

| Metodo | Ruta | Descripcion |
|---|---|---|
| GET | `/cluster` | Id del cluster, controlador y brokers con su rack |

### Errores

| Codigo | Cuando |
|---|---|
| 400 | Datos invalidos (con el detalle de cada campo) o rechazados por Kafka |
| 403 | Borrar un topico protegido |
| 404 | El topico o el grupo no existe |
| 409 | El topico ya existe o el grupo tiene consumidores activos |
| 502 | Kafka no respondio a tiempo (`kafkaadmin.timeout-ms`) |

## Topicos de la solucion

| Topico | Particiones | Replicas | cleanup.policy | Retencion | Produce | Consumen (grupo) |
|---|---|---|---|---|---|---|
| `digitalfix.ordenes.actividad` | 3 | 3 | delete | 7 dias | workorders | report (`report-tiempo-real`), BFF (`bff-panel-<host>`) |
| `digitalfix.sla.alertas` | 3 | 3 | compact,delete | 30 dias | report | notify (`notify-avisos-sla`), BFF |
| `*.DLT` | 3 | 3 | delete | 28 / 30 dias | report, notify | revision manual en Kafka UI |

Todos con `min.insync.replicas=2`: con `acks=all`, una escritura se confirma cuando
dos de las tres replicas la tienen, asi el cluster sigue aceptando mensajes con un
broker caido sin perder datos.

## Ejecutar

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9092,localhost:9093,localhost:9094 ./mvnw spring-boot:run
```

Puerto 8089 (`PUERTO`). En `digitalfix-infra` se levanta junto al resto con
`docker compose up`.

## Pruebas

`./mvnw test`: validaciones de topicos y, contra un broker de Kafka embebido, el
ciclo completo de un topico (crear, rechazar duplicados y replicas imposibles,
modificar configuracion, aumentar particiones, borrar con confirmacion y respetar
los protegidos) y el lag de un consumer group antes y despues de mover sus offsets.

## Tecnologias

Java 21, Spring Boot 3.3.5, Spring for Apache Kafka (AdminClient), Actuator.

## Integrantes

| Integrante | GitHub |
|---|---|
| Kevin Rojas | @khrojasdev |
| Christopher Perez | @ChrisPerezV |
| Diego Lopez | @DiegoLopez-f |
