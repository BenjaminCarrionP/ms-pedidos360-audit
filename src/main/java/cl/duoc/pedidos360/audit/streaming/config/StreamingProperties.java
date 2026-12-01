package cl.duoc.pedidos360.audit.streaming.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/**
 * Tópicos que consume auditoría y política de reintentos (prefijo {@code pedidos360.kafka}).
 *
 * @param ordersTopic    ciclo de vida de los pedidos (key = orderId)
 * @param inventoryTopic estado de inventario por producto, compactado (key = productId)
 * @param retry          reintentos ante errores transitorios antes de enviar el evento al DLT
 */
@Validated
@ConfigurationProperties(prefix = "pedidos360.kafka")
public record StreamingProperties(@NotBlank String ordersTopic, @NotBlank String inventoryTopic,
                                  @Valid @NotNull Retry retry) {

    public record Retry(@Min(0) int attempts, @NotNull Duration initialInterval, double multiplier,
                        @NotNull Duration maxInterval) {
    }
}
