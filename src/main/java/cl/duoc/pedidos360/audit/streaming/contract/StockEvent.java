package cl.duoc.pedidos360.audit.streaming.contract;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Evento de inventario tal como lo publica ms-pedidos360-catalog en pedidos360.inventario.stock (tópico
 * compactado, key = productId). Trae el estado completo del producto, no solo la diferencia: por eso basta
 * con el último evento de cada producto para conocer el inventario actual.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record StockEvent(
        @NotNull @Min(1) Integer schemaVersion,
        @NotBlank String eventId,
        @NotBlank String eventType,
        @NotNull @Positive Long productId,
        @NotBlank String sku,
        String productName,
        BigDecimal price,
        Boolean active,
        Integer previousStock,
        @NotNull @PositiveOrZero Integer stock,
        Integer delta,
        Boolean lowStock,
        Integer lowStockThreshold,
        String actor,
        String source,
        @NotNull Instant occurredAt) {

    /** Foto del estado que catalog publica al arrancar: no es un movimiento de stock. */
    public static final String SNAPSHOT = "SINCRONIZACION";
    public static final String DELETED = "PRODUCTO_ELIMINADO";
}
