package cl.duoc.pedidos360.audit.streaming;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

/**
 * Dónde y cuándo llegó un evento: tópico, partición, offset y key. Se usa en los logs (contexto para rastrear
 * cualquier evento en Kafka UI) y en el registro de eventos procesados (idempotencia y métricas del stream).
 */
public record EventMetadata(String topic, int partition, long offset, String key, Instant receivedAt) {

    public static final String EVENT_ID_HEADER = "pedidos360-event-id";
    public static final String EVENT_TYPE_HEADER = "pedidos360-event-type";
    public static final String ACTOR_HEADER = "pedidos360-actor";

    public static EventMetadata of(ConsumerRecord<?, ?> record) {
        return new EventMetadata(record.topic(), record.partition(), record.offset(),
                record.key() == null ? null : record.key().toString(), Instant.now());
    }

    public static String header(ConsumerRecord<?, ?> record, String name) {
        Header h = record.headers().lastHeader(name);
        return h == null || h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    /** Identificador estable para un registro sin eventId (p. ej. un tombstone sin headers). */
    public String position() {
        return topic + "-" + partition + "@" + offset;
    }

    @Override
    public String toString() {
        return position() + " key=" + key;
    }
}
