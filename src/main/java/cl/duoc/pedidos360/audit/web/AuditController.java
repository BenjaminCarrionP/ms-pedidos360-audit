package cl.duoc.pedidos360.audit.web;

import cl.duoc.pedidos360.audit.model.AuditEntry;
import cl.duoc.pedidos360.audit.model.AuditEntry.Entity;
import cl.duoc.pedidos360.audit.model.AuditEntry.Outcome;
import cl.duoc.pedidos360.audit.repository.AuditEntryRepository;
import org.springframework.data.domain.PageRequest;
import org.springframework.web.bind.annotation.*;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Consulta de la auditoría (solo lectura).
 * <pre>
 * GET /api/audit?entity=PEDIDO&amp;entityId=12&amp;actor=&amp;eventType=&amp;outcome=&amp;limit=50   registros, del más reciente
 * GET /api/audit/summary                                                       totales de las últimas 24 h
 * </pre>
 */
@RestController
@RequestMapping("/api/audit")
public class AuditController {

    private static final int MAX_LIMIT = 200;

    private final AuditEntryRepository repository;

    public AuditController(AuditEntryRepository repository) {
        this.repository = repository;
    }

    public record AuditView(Long id, String eventId, String entity, String entityId, String eventType, String actor,
                            String outcome, String summary, String topic, int partition, long offset,
                            Instant occurredAt, Instant recordedAt, String payload) {

        static AuditView of(AuditEntry a) {
            return new AuditView(a.getId(), a.getEventId(), a.getEntity().name(), a.getEntityId(), a.getEventType(),
                    a.getActor(), a.getOutcome().name(), a.getSummary(), a.getTopic(), a.getPartition(),
                    a.getOffset(), a.getOccurredAt(), a.getRecordedAt(), a.getPayload());
        }
    }

    public record Summary(Instant since, long total, long rejected, Map<String, Long> byEventType,
                          Map<String, Long> byActor) {
    }

    @GetMapping
    public List<AuditView> search(@RequestParam(required = false) Entity entity,
                                  @RequestParam(required = false) String entityId,
                                  @RequestParam(required = false) String actor,
                                  @RequestParam(required = false) String eventType,
                                  @RequestParam(required = false) Outcome outcome,
                                  @RequestParam(defaultValue = "50") int limit) {
        int size = Math.min(Math.max(limit, 1), MAX_LIMIT);
        return repository.search(entity, blankToNull(entityId), blankToNull(actor), blankToNull(eventType), outcome,
                PageRequest.of(0, size)).stream().map(AuditView::of).toList();
    }

    @GetMapping("/summary")
    public Summary summary() {
        Instant since = Instant.now().minus(Duration.ofHours(24));
        Map<String, Long> byType = new LinkedHashMap<>();
        repository.countByEventTypeSince(since).forEach(c -> byType.put(c.getLabel(), c.getTotal()));
        Map<String, Long> byActor = new LinkedHashMap<>();
        repository.countByActorSince(since).forEach(c -> byActor.put(c.getLabel(), c.getTotal()));
        return new Summary(since, repository.countByRecordedAtAfter(since),
                repository.countByOutcomeAndRecordedAtAfter(Outcome.RECHAZADO, since), byType, byActor);
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }
}
