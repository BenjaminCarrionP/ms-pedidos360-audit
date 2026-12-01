# ms-pedidos360-audit

**Auditoría** de Pedidos360 (DSY1107 · Desarrollo Cloud Native I). Registra cada evento de negocio que pasa por
Kafka (quién hizo qué, cuándo y dónde está en Kafka) y los eventos **rechazados** que terminaron en un Dead Letter
Topic, con el motivo.

Es un consumer group distinto (`pedidos360-auditoria`) que lee los **mismos tópicos** que reportería. Kafka le
entrega todos los eventos por separado, con sus propios offsets: si auditoría se atrasa o se cae, reportería no
se entera, y al volver retoma donde quedó (publicar/suscribir con historial).

| Listener | Tópicos | Qué registra |
|---|---|---|
| `auditoria-pedidos` | `pedidos360.pedidos.eventos` | `Pedido #12: CREADO → ACEPTADO (por operador1)` |
| `auditoria-inventario` | `pedidos360.inventario.stock` | `Producto CAF-001: stock 40 → 37 (VENTA, por sistema)`, eliminaciones (tombstones) |
| `auditoria-rechazados` | `*.DLT` (como texto) | `Evento rechazado (pedidos360.pedidos.eventos-0@5, grupo pedidos360-reporteria): DeserializationException: ...` |

Cada registro (`AUDIT_ENTRY`, esquema `audit` en RDS) es de solo inserción e idempotente: `eventId` único y
posición en Kafka (tópico + partición + offset) única. Guarda también el evento completo en JSON.

## API

| Método | Ruta | Descripción |
|---|---|---|
| GET | `/api/audit?entity=PEDIDO\|PRODUCTO&entityId=&actor=&eventType=&outcome=OK\|RECHAZADO&limit=50` | Registros, del más reciente (máx. 200) |
| GET | `/api/audit/summary` | Totales de las últimas 24 h: eventos, rechazados, por tipo y por usuario |

El manejo de errores del consumidor es el mismo que en reportería: `ErrorHandlingDeserializer`, validación del
DTO, DLT inmediato para errores permanentes y reintentos con espera exponencial para los transitorios. El listener
de rechazados nunca lanza excepciones, porque un DLT no tiene a su vez otro DLT.

## Ejecutar y probar

```bash
./mvnw spring-boot:run     # puerto 8087
./mvnw test                # 5 pruebas con Kafka embebido: ciclo de vida, duplicados, stock y tombstone,
                           # evento inválido → DLT → registro RECHAZADO con el motivo, y grupo independiente
```
