package cl.duoc.pedidos360.catalog.messaging.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Nombres de exchanges, claves de enrutamiento y colas, centralizados en application.yml
 * (prefijo {@code pedidos360.messaging}). El productor los lee de aquí; no hay nombres escritos en el código.
 */
@Validated
@ConfigurationProperties(prefix = "pedidos360.messaging")
public record MessagingProperties(
        @Valid @NotNull Exchanges exchanges,
        @Valid @NotNull RoutingKeys routingKeys,
        @Valid @NotNull Queues queues) {

    /**
     * @param events     topic donde se publican los eventos de catálogo
     * @param deadLetter DLX compartida: aquí llegan también los mensajes que el broker no pudo enrutar
     */
    public record Exchanges(@NotBlank String events, @NotBlank String deadLetter) {
    }

    /**
     * @param lowStock    evento de stock bajo
     * @param undelivered clave con que los mensajes no enrutables llegan a su DLQ
     */
    public record RoutingKeys(@NotBlank String lowStock, @NotBlank String undelivered) {
    }

    /** @param undelivered DLQ de los mensajes que el broker devolvió por no tener cola de destino */
    public record Queues(@NotBlank String undelivered) {
    }
}
