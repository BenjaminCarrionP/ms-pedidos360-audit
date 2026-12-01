package cl.duoc.pedidos360.audit.streaming.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/**
 * Evento de pedido tal como lo publica ms-pedidos360-orders en pedidos360.pedidos.eventos. Es la vista de
 * auditoría del contrato: declara solo los campos que usa y <b>ignora los desconocidos</b>, así el productor
 * puede agregar campos sin romper a este consumidor (evolución compatible del esquema).
 * <p>
 * Las anotaciones de Bean Validation son el contrato mínimo: un evento que no las cumple no se puede
 * procesar (ni reintentar con éxito) y se envía al Dead Letter Topic.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record OrderEvent(
        @NotNull @Min(1) Integer schemaVersion,
        @NotBlank String eventId,
        @NotBlank String eventType,
        @NotNull @Positive Long orderId,
        String customerId,
        String customerName,
        String previousStatus,
        @NotBlank String status,
        @NotNull @PositiveOrZero BigDecimal total,
        @PositiveOrZero Integer units,
        List<@Valid Line> items,
        String actor,
        String source,
        @NotNull Instant occurredAt) {

    public static final String CREATED = "PEDIDO_CREADO";
    public static final String STATUS_CHANGED = "PEDIDO_ESTADO_CAMBIADO";
    public static final String DELETED = "PEDIDO_ELIMINADO";

    public OrderEvent {
        items = items == null ? List.of() : items;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Line(@NotNull Long productId, String productName, @NotNull @Positive Integer quantity,
                       BigDecimal unitPrice, @NotNull @PositiveOrZero BigDecimal subtotal) {
    }
}
