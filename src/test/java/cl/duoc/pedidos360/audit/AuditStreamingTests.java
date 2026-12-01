package cl.duoc.pedidos360.audit;

import cl.duoc.pedidos360.audit.model.AuditEntry;
import cl.duoc.pedidos360.audit.repository.AuditEntryRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.web.servlet.MockMvc;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Consumidores de auditoría contra un Kafka embebido. Comparten contexto: cada prueba usa sus propios ids.
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "pedidos360.kafka.retry.attempts=1",
        "pedidos360.kafka.retry.initial-interval=100ms"})
@EmbeddedKafka(partitions = 3, topics = {AuditStreamingTests.ORDERS, AuditStreamingTests.INVENTORY,
        AuditStreamingTests.ORDERS + ".DLT", AuditStreamingTests.INVENTORY + ".DLT"})
@AutoConfigureMockMvc
class AuditStreamingTests {

    static final String ORDERS = "pedidos360.pedidos.eventos";
    static final String INVENTORY = "pedidos360.inventario.stock";

    @Autowired
    MockMvc mvc;

    @Autowired
    EmbeddedKafkaBroker broker;

    @Autowired
    AuditEntryRepository repository;

    @Autowired
    KafkaListenerEndpointRegistry registry;

    private void send(ProducerRecord<String, String> record) {
        KafkaTemplate<String, String> template = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
                KafkaTestUtils.producerProps(broker), new StringSerializer(), new StringSerializer()));
        try {
            template.send(record).join();
        } finally {
            template.destroy();
        }
    }

    private void send(String topic, String key, String json) {
        send(new ProducerRecord<>(topic, key, json));
    }

    static String orderEvent(String eventId, String type, long orderId, String previous, String status, String actor) {
        return """
                {"schemaVersion":1,"eventId":"%s","eventType":"%s","orderId":%d,"customerId":"user-1",
                 "customerName":"Ana","previousStatus":%s,"status":"%s","total":3500,"units":5,"items":[],
                 "actor":"%s","source":"ms-pedidos360-orders","occurredAt":"%s"}
                """.formatted(eventId, type, orderId, previous == null ? "null" : "\"" + previous + "\"", status, actor,
                Instant.now());
    }

    private List<AuditEntry> entriesFor(AuditEntry.Entity entity, String id) {
        return repository.findAll().stream()
                .filter(a -> a.getEntity() == entity && id.equals(a.getEntityId())).toList();
    }

    static void eventually(ThrowingRunnable check) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (true) {
            try {
                check.run();
                return;
            } catch (AssertionError | Exception ex) {
                if (System.currentTimeMillis() > deadline) {
                    throw ex;
                }
                Thread.sleep(200);
            }
        }
    }

    interface ThrowingRunnable {
        void run() throws Exception;
    }

    @Test
    void registraElCicloDeVidaDeUnPedidoConQuienLoHizo() throws Exception {
        send(ORDERS, "11", orderEvent(UUID.randomUUID().toString(), "PEDIDO_CREADO", 11, null, "CREADO", "Ana"));
        send(ORDERS, "11", orderEvent(UUID.randomUUID().toString(), "PEDIDO_ESTADO_CAMBIADO", 11, "CREADO",
                "ACEPTADO", "operador1"));

        eventually(() -> assertThat(entriesFor(AuditEntry.Entity.PEDIDO, "11")).hasSize(2));
        mvc.perform(get("/api/audit").param("entity", "PEDIDO").param("entityId", "11"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(2)))
                .andExpect(jsonPath("$[*].summary", hasItem("Pedido #11: CREADO → ACEPTADO (por operador1)")))
                .andExpect(jsonPath("$[*].actor", hasItem("operador1")))
                .andExpect(jsonPath("$[0].topic", is(ORDERS)))
                .andExpect(jsonPath("$[0].payload", containsString("\"orderId\":11")));
    }

    @Test
    void unEventoDuplicadoSeAuditaUnaSolaVez() throws Exception {
        String json = orderEvent(UUID.randomUUID().toString(), "PEDIDO_CREADO", 22, null, "CREADO", "Ana");
        send(ORDERS, "22", json);
        send(ORDERS, "22", json);
        send(ORDERS, "22", orderEvent(UUID.randomUUID().toString(), "PEDIDO_ELIMINADO", 22, "CREADO", "CREADO",
                "admin1"));

        eventually(() -> assertThat(entriesFor(AuditEntry.Entity.PEDIDO, "22"))
                .extracting(AuditEntry::getEventType).contains("PEDIDO_ELIMINADO"));
        assertThat(entriesFor(AuditEntry.Entity.PEDIDO, "22")).hasSize(2);
    }

    @Test
    void registraMovimientosDeStockYProductosEliminados() throws Exception {
        send(INVENTORY, "33", """
                {"schemaVersion":1,"eventId":"%s","eventType":"VENTA","productId":33,"sku":"AUD-033",
                 "productName":"Producto","price":1000,"active":true,"previousStock":6,"stock":4,"delta":-2,
                 "lowStock":true,"lowStockThreshold":5,"actor":"sistema","occurredAt":"%s"}
                """.formatted(UUID.randomUUID(), Instant.now()));
        ProducerRecord<String, String> tombstone = new ProducerRecord<>(INVENTORY, "33", null);
        tombstone.headers().add("pedidos360-event-type", "PRODUCTO_ELIMINADO".getBytes(StandardCharsets.UTF_8));
        tombstone.headers().add("pedidos360-actor", "admin1".getBytes(StandardCharsets.UTF_8));
        send(tombstone);

        eventually(() -> assertThat(entriesFor(AuditEntry.Entity.PRODUCTO, "33")).hasSize(2));
        assertThat(entriesFor(AuditEntry.Entity.PRODUCTO, "33")).extracting(AuditEntry::getSummary)
                .contains("Producto AUD-033: stock 6 → 4 (VENTA, por sistema) · STOCK BAJO",
                        "Producto #33 eliminado por admin1");
    }

    @Test
    void unEventoInvalidoSeRechazaVaAlDltYQuedaAuditadoConElMotivo() throws Exception {
        send(ORDERS, "44", "{no es json");

        eventually(() -> assertThat(repository.findAll()).anySatisfy(a -> {
            assertThat(a.getOutcome()).isEqualTo(AuditEntry.Outcome.RECHAZADO);
            assertThat(a.getRecordKey()).isEqualTo("44");
        }));
        AuditEntry rejected = repository.findAll().stream()
                .filter(a -> a.getOutcome() == AuditEntry.Outcome.RECHAZADO && "44".equals(a.getRecordKey()))
                .findFirst().orElseThrow();
        assertThat(rejected.getTopic()).isEqualTo(ORDERS + ".DLT");
        assertThat(rejected.getSummary()).contains(ORDERS + "-").contains("grupo pedidos360-auditoria")
                .contains("DeserializationException").doesNotContain("0000");
        assertThat(rejected.getPayload()).isEqualTo("{no es json");
        mvc.perform(get("/api/audit/summary")).andExpect(status().isOk())
                .andExpect(jsonPath("$.rejected", greaterThanOrEqualTo(1)));
    }

    @Test
    void elGrupoDeAuditoriaEsIndependienteDelDeReporteria() {
        for (String id : List.of("auditoria-pedidos", "auditoria-inventario", "auditoria-rechazados")) {
            var container = (ConcurrentMessageListenerContainer<?, ?>) registry.getListenerContainer(id);
            assertThat(container).isNotNull();
            assertThat(container.getGroupId()).isEqualTo("pedidos360-auditoria");
        }
    }
}
