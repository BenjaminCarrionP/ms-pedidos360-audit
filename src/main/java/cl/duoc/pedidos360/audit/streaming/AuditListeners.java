package cl.duoc.pedidos360.audit.streaming;

import cl.duoc.pedidos360.audit.model.AuditEntry.Entity;
import cl.duoc.pedidos360.audit.service.AuditService;
import cl.duoc.pedidos360.audit.streaming.contract.OrderEvent;
import cl.duoc.pedidos360.audit.streaming.contract.StockEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumidores de auditoría (grupo pedidos360-auditoria). Es un grupo distinto al de reportería, así que recibe
 * por su cuenta <b>todos</b> los eventos de los mismos tópicos (publicar/suscribir), a su propio ritmo y con sus
 * propios offsets: si auditoría se atrasa o se cae, reportería no se entera.
 * <p>
 * Los listeners son adaptadores: validan el DTO y delegan en {@link AuditService}. Ante un error lanzan la
 * excepción y el manejador de errores reintenta o envía al DLT.
 */
@Component
public class AuditListeners {

    private static final Logger log = LoggerFactory.getLogger(AuditListeners.class);

    private final AuditService audit;
    private final EventValidator validator;

    public AuditListeners(AuditService audit, EventValidator validator) {
        this.audit = audit;
        this.validator = validator;
    }

    @KafkaListener(id = "auditoria-pedidos", idIsGroup = false, topics = "${pedidos360.kafka.orders-topic}",
            properties = "spring.json.value.default.type=cl.duoc.pedidos360.audit.streaming.contract.OrderEvent")
    public void onOrderEvent(ConsumerRecord<String, OrderEvent> record) {
        EventMetadata meta = EventMetadata.of(record);
        audit.recordOrder(validator.validate(record.value(), meta), meta);
    }

    @KafkaListener(id = "auditoria-inventario", idIsGroup = false, topics = "${pedidos360.kafka.inventory-topic}",
            properties = "spring.json.value.default.type=cl.duoc.pedidos360.audit.streaming.contract.StockEvent")
    public void onStockEvent(ConsumerRecord<String, StockEvent> record) {
        EventMetadata meta = EventMetadata.of(record);
        if (record.value() == null) {
            // Tombstone: el producto se eliminó; tipo de evento, eventId y usuario vienen en los headers.
            audit.recordStock(null, meta.key(),
                    headerOr(record, EventMetadata.EVENT_ID_HEADER, meta.position()),
                    headerOr(record, EventMetadata.EVENT_TYPE_HEADER, StockEvent.DELETED),
                    EventMetadata.header(record, EventMetadata.ACTOR_HEADER), meta);
            return;
        }
        StockEvent event = validator.validate(record.value(), meta);
        audit.recordStock(event, String.valueOf(event.productId()), event.eventId(), event.eventType(), event.actor(),
                meta);
    }

    /**
     * Eventos rechazados: lee los Dead Letter Topics como texto (pueden ser JSON inválido) y los registra con el
     * motivo que dejó el manejador de errores en los headers. Nunca lanza excepciones: un DLT no tiene a su vez
     * otro DLT, y un registro defectuoso aquí no debe detener la auditoría.
     */
    @KafkaListener(id = "auditoria-rechazados", idIsGroup = false,
            topics = {"${pedidos360.kafka.orders-topic}.DLT", "${pedidos360.kafka.inventory-topic}.DLT"},
            properties = "spring.deserializer.value.delegate.class=org.apache.kafka.common.serialization.StringDeserializer")
    public void onRejected(ConsumerRecord<String, String> record) {
        EventMetadata meta = EventMetadata.of(record);
        try {
            // Partición (int) y offset (long) de origen vienen en binario; el resto como texto.
            String original = headerOr(record, "kafka_dlt-original-topic", "?") + "-"
                    + number(record, "kafka_dlt-original-partition") + "@"
                    + number(record, "kafka_dlt-original-offset")
                    + ", grupo " + headerOr(record, "kafka_dlt-original-consumer-group", "?");
            String reason = headerOr(record, "kafka_dlt-exception-cause-fqcn",
                    headerOr(record, "kafka_dlt-exception-fqcn", "Error"));
            reason = reason.substring(reason.lastIndexOf('.') + 1) + ": "
                    + rootMessage(record, headerOr(record, "kafka_dlt-exception-message", "sin detalle"));
            Entity entity = record.topic().contains("inventario") ? Entity.PRODUCTO : Entity.PEDIDO;
            audit.recordRejected(meta, entity, original, reason, record.value());
        } catch (RuntimeException ex) {
            log.error("[AUDITORIA] No se pudo registrar el evento rechazado {}: {}", meta, ex.getMessage());
        }
    }

    private static String number(ConsumerRecord<?, ?> record, String name) {
        var h = record.headers().lastHeader(name);
        if (h == null || h.value() == null) {
            return "?";
        }
        byte[] v = h.value();
        return switch (v.length) {
            case 4 -> String.valueOf(java.nio.ByteBuffer.wrap(v).getInt());
            case 8 -> String.valueOf(java.nio.ByteBuffer.wrap(v).getLong());
            default -> new String(v, java.nio.charset.StandardCharsets.UTF_8);
        };
    }

    /** La causa real (p. ej. el error de Jackson) está en la última línea "Caused by:" del stacktrace. */
    private static String rootMessage(ConsumerRecord<?, ?> record, String fallback) {
        String stack = EventMetadata.header(record, "kafka_dlt-exception-stacktrace");
        if (stack == null) {
            return fallback;
        }
        String cause = null;
        for (String line : stack.split("\\R")) {
            if (line.startsWith("Caused by: ")) {
                cause = line.substring("Caused by: ".length());
            }
        }
        if (cause == null) {
            return fallback;
        }
        String message = cause.contains(": ") ? cause.substring(cause.indexOf(": ") + 2) : cause;
        return message.length() > 200 ? message.substring(0, 200) + "…" : message;
    }

    private static String headerOr(ConsumerRecord<?, ?> record, String name, String fallback) {
        String value = EventMetadata.header(record, name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
