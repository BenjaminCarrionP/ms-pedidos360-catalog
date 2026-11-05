package cl.duoc.pedidos360.catalog.event;

import cl.duoc.pedidos360.catalog.model.Product;

import java.time.Instant;

/**
 * Evento de dominio: un movimiento de stock dejó un producto en el umbral de stock bajo o por debajo.
 * Lo publica {@code ProductService} con el mecanismo de eventos de Spring (no sabe nada de RabbitMQ).
 */
public record LowStockDetectedEvent(Long productId, String sku, String productName, Integer stock,
                                    Integer threshold, Instant occurredAt) {

    public static LowStockDetectedEvent of(Product product, int threshold) {
        return new LowStockDetectedEvent(product.getId(), product.getSku(), product.getName(), product.getStock(),
                threshold, Instant.now());
    }
}
