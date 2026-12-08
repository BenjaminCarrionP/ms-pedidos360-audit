package cl.duoc.pedidos360.audit.model;

import jakarta.persistence.*;

import java.time.Instant;

/**
 * Registro de auditoría: un evento de negocio (o un evento rechazado) con quién lo originó, qué cambió y dónde
 * está en Kafka (tópico, partición, offset), para poder rastrearlo en Kafka UI. Es de solo inserción: la
 * auditoría nunca modifica ni borra registros.
 * <p>
 * {@code eventId} es único (idempotencia: un evento entregado dos veces se registra una sola vez) y también lo
 * es la posición en Kafka (tópico + partición + offset), que identifica a los tombstones y eventos rechazados.
 */
@Entity
@Table(name = "AUDIT_ENTRY",
        uniqueConstraints = @UniqueConstraint(name = "UK_AUDIT_POSITION",
                columnNames = {"TOPIC", "PARTITION_NO", "OFFSET_NO"}),
        indexes = {
                @Index(name = "IX_AUDIT_ENTITY", columnList = "ENTITY, ENTITY_ID"),
                @Index(name = "IX_AUDIT_RECORDED", columnList = "RECORDED_AT")})
public class AuditEntry {

    public enum Entity { PEDIDO, PRODUCTO }

    /** OK = evento de negocio aplicado; RECHAZADO = llegó al DLT porque no se pudo procesar. */
    public enum Outcome { OK, RECHAZADO }

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "ID")
    private Long id;

    @Column(name = "EVENT_ID", nullable = false, unique = true, length = 120)
    private String eventId;

    @Column(name = "TOPIC", nullable = false, length = 120)
    private String topic;

    @Column(name = "PARTITION_NO", nullable = false)
    private int partition;

    @Column(name = "OFFSET_NO", nullable = false)
    private long offset;

    @Column(name = "RECORD_KEY", length = 80)
    private String recordKey;

    @Enumerated(EnumType.STRING)
    @Column(name = "ENTITY", nullable = false, length = 20)
    private Entity entity;

    @Column(name = "ENTITY_ID", length = 80)
    private String entityId;

    @Column(name = "EVENT_TYPE", nullable = false, length = 40)
    private String eventType;

    @Column(name = "ACTOR", length = 150)
    private String actor;

    @Enumerated(EnumType.STRING)
    @Column(name = "OUTCOME", nullable = false, length = 20)
    private Outcome outcome;

    @Column(name = "SUMMARY", nullable = false, length = 500)
    private String summary;

    /**
     * Evento completo en JSON (null en un tombstone). Texto largo y no @Lob: en PostgreSQL un @Lob String se guarda
     * como large object (oid), que no se puede leer fuera de una transacción ("Large Objects may not be used in
     * auto-commit mode") y rompía GET /api/audit.
     */
    @Column(name = "PAYLOAD", length = 1_048_576)
    private String payload;

    @Column(name = "OCCURRED_AT")
    private Instant occurredAt;

    @Column(name = "RECORDED_AT", nullable = false)
    private Instant recordedAt;

    protected AuditEntry() {
    }

    public AuditEntry(String eventId, String topic, int partition, long offset, String recordKey, Entity entity,
                      String entityId, String eventType, String actor, Outcome outcome, String summary, String payload,
                      Instant occurredAt, Instant recordedAt) {
        this.eventId = eventId;
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.recordKey = recordKey;
        this.entity = entity;
        this.entityId = entityId;
        this.eventType = eventType;
        this.actor = actor;
        this.outcome = outcome;
        this.summary = summary.length() > 500 ? summary.substring(0, 497) + "..." : summary;
        this.payload = payload;
        this.occurredAt = occurredAt;
        this.recordedAt = recordedAt;
    }

    public Long getId() { return id; }
    public String getEventId() { return eventId; }
    public String getTopic() { return topic; }
    public int getPartition() { return partition; }
    public long getOffset() { return offset; }
    public String getRecordKey() { return recordKey; }
    public Entity getEntity() { return entity; }
    public String getEntityId() { return entityId; }
    public String getEventType() { return eventType; }
    public String getActor() { return actor; }
    public Outcome getOutcome() { return outcome; }
    public String getSummary() { return summary; }
    public String getPayload() { return payload; }
    public Instant getOccurredAt() { return occurredAt; }
    public Instant getRecordedAt() { return recordedAt; }
}
