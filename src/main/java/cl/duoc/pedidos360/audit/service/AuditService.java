package cl.duoc.pedidos360.audit.service;

import cl.duoc.pedidos360.audit.model.AuditEntry;
import cl.duoc.pedidos360.audit.model.AuditEntry.Entity;
import cl.duoc.pedidos360.audit.model.AuditEntry.Outcome;
import cl.duoc.pedidos360.audit.repository.AuditEntryRepository;
import cl.duoc.pedidos360.audit.streaming.EventMetadata;
import cl.duoc.pedidos360.audit.streaming.contract.OrderEvent;
import cl.duoc.pedidos360.audit.streaming.contract.StockEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.text.NumberFormat;
import java.time.Instant;
import java.util.Locale;

/**
 * Lógica de auditoría: arma el registro legible de cada evento ("quién hizo qué") y lo guarda una sola vez.
 * No conoce Kafka más allá de los metadatos de posición que recibe para trazabilidad.
 */
@Service
public class AuditService {

    private static final Logger log = LoggerFactory.getLogger("pedidos360.auditoria");

    private final AuditEntryRepository repository;
    private final JsonMapper json;

    public AuditService(AuditEntryRepository repository, JsonMapper json) {
        this.repository = repository;
        this.json = json;
    }

    @Transactional
    public boolean recordOrder(OrderEvent e, EventMetadata meta) {
        String who = actor(e.actor());
        String summary = switch (e.eventType()) {
            case OrderEvent.CREATED -> "Pedido #%d creado para %s: %d unidades, total %s".formatted(e.orderId(),
                    e.customerName() == null ? e.customerId() : e.customerName(), e.units() == null ? 0 : e.units(),
                    money(e.total()));
            case OrderEvent.STATUS_CHANGED -> "Pedido #%d: %s → %s (por %s)".formatted(e.orderId(),
                    e.previousStatus(), e.status(), who);
            case OrderEvent.DELETED -> "Pedido #%d eliminado por %s (estaba %s)".formatted(e.orderId(), who,
                    e.status());
            default -> "Pedido #%d: evento %s".formatted(e.orderId(), e.eventType());
        };
        return save(new AuditEntry(e.eventId(), meta.topic(), meta.partition(), meta.offset(), meta.key(),
                Entity.PEDIDO, String.valueOf(e.orderId()), e.eventType(), who, Outcome.OK, summary, toJson(e),
                e.occurredAt(), meta.receivedAt()));
    }

    /** @param e null si es un tombstone (producto eliminado) */
    @Transactional
    public boolean recordStock(StockEvent e, String productId, String eventId, String eventType, String actor,
                               EventMetadata meta) {
        String who = actor(e == null ? actor : e.actor());
        String summary;
        if (e == null) {
            summary = "Producto #%s eliminado por %s".formatted(productId, who);
        } else if (StockEvent.SNAPSHOT.equals(e.eventType())) {
            summary = "Producto %s sincronizado: stock %d".formatted(e.sku(), e.stock());
        } else if (e.previousStock() == null) {
            summary = "Producto %s (%s) creado con stock %d por %s".formatted(e.sku(), e.productName(), e.stock(), who);
        } else {
            summary = "Producto %s: stock %d → %d (%s, por %s)%s".formatted(e.sku(), e.previousStock(), e.stock(),
                    e.eventType(), who, Boolean.TRUE.equals(e.lowStock()) ? " · STOCK BAJO" : "");
        }
        return save(new AuditEntry(eventId, meta.topic(), meta.partition(), meta.offset(), meta.key(),
                Entity.PRODUCTO, productId, eventType, who, Outcome.OK, summary, e == null ? null : toJson(e),
                e == null ? meta.receivedAt() : e.occurredAt(), meta.receivedAt()));
    }

    /**
     * Evento que llegó a un Dead Letter Topic: no se aplicó en ningún consumidor. Queda registrado con el motivo
     * para que alguien lo revise (y, si corresponde, lo corrija y lo vuelva a publicar).
     */
    @Transactional
    public boolean recordRejected(EventMetadata meta, Entity entity, String originalPosition, String reason,
                                  String rawValue) {
        String eventId = "dlt:" + meta.position();
        String summary = "Evento rechazado (%s): %s".formatted(originalPosition, reason);
        return save(new AuditEntry(eventId, meta.topic(), meta.partition(), meta.offset(), meta.key(), entity,
                meta.key(), "EVENTO_RECHAZADO", null, Outcome.RECHAZADO, summary, rawValue, null,
                meta.receivedAt()));
    }

    private boolean save(AuditEntry entry) {
        if (repository.existsByEventId(entry.getEventId())
                || repository.existsByTopicAndPartitionAndOffset(entry.getTopic(), entry.getPartition(),
                entry.getOffset())) {
            log.info("[DUPLICADO] eventId={} ({}-{}@{}): ya auditado, se ignora", entry.getEventId(),
                    entry.getTopic(), entry.getPartition(), entry.getOffset());
            return false;
        }
        repository.save(entry);
        log.info("[AUDITORIA] {} {}", entry.getOutcome(), entry.getSummary());
        return true;
    }

    private String toJson(Object event) {
        return json.writeValueAsString(event);
    }

    private static String actor(String actor) {
        return actor == null || actor.isBlank() ? "sistema" : actor;
    }

    private static String money(BigDecimal amount) {
        // NumberFormat no es seguro entre hilos (hay 3 consumidores en paralelo): una instancia por llamada.
        return amount == null ? "-" : NumberFormat.getCurrencyInstance(Locale.of("es", "CL")).format(amount);
    }
}
