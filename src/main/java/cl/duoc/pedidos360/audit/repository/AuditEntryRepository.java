package cl.duoc.pedidos360.audit.repository;

import cl.duoc.pedidos360.audit.model.AuditEntry;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.time.Instant;
import java.util.List;

public interface AuditEntryRepository extends JpaRepository<AuditEntry, Long> {

    boolean existsByEventId(String eventId);

    boolean existsByTopicAndPartitionAndOffset(String topic, int partition, long offset);

    /** Búsqueda con filtros opcionales (null = sin filtro), del más reciente al más antiguo. */
    @Query("select a from AuditEntry a where (:entity is null or a.entity = :entity) "
            + "and (:entityId is null or a.entityId = :entityId) "
            + "and (:actor is null or a.actor = :actor) "
            + "and (:eventType is null or a.eventType = :eventType) "
            + "and (:outcome is null or a.outcome = :outcome) "
            + "order by a.recordedAt desc, a.id desc")
    List<AuditEntry> search(AuditEntry.Entity entity, String entityId, String actor, String eventType,
                            AuditEntry.Outcome outcome, Pageable page);

    interface Count {
        String getLabel();
        long getTotal();
    }

    @Query("select a.eventType as label, count(a) as total from AuditEntry a where a.recordedAt > :since "
            + "group by a.eventType order by count(a) desc")
    List<Count> countByEventTypeSince(Instant since);

    @Query("select a.actor as label, count(a) as total from AuditEntry a where a.recordedAt > :since "
            + "and a.actor is not null group by a.actor order by count(a) desc")
    List<Count> countByActorSince(Instant since);

    long countByOutcomeAndRecordedAtAfter(AuditEntry.Outcome outcome, Instant since);

    long countByRecordedAtAfter(Instant since);
}
