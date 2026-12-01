package cl.duoc.pedidos360.catalog.streaming.config;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Streaming con Kafka (prefijo {@code pedidos360.kafka} en application.yml). Los nombres de los tópicos viven
 * aquí; la creación y configuración de los tópicos (particiones, réplicas, retención) es responsabilidad de
 * ms-pedidos360-kafka-admin.
 *
 * @param inventoryTopic           tópico compactado con el estado de inventario por producto (key = productId)
 * @param snapshotOnStartup        si true, al arrancar publica el estado de todos los productos (SINCRONIZACION)
 */
@Validated
@ConfigurationProperties(prefix = "pedidos360.kafka")
public record StreamingProperties(@NotBlank String inventoryTopic, boolean snapshotOnStartup) {
}
