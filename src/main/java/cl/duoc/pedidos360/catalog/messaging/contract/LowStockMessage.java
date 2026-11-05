package cl.duoc.pedidos360.catalog.messaging.contract;

import cl.duoc.pedidos360.catalog.event.LowStockDetectedEvent;

import java.time.Instant;
import java.util.UUID;

/**
 * Mensaje publicado en pedidos360.eventos con la clave catalogo.stock.bajo. Es el contrato con el consumidor
 * (ms-pedidos360-notifications): agregar campos es compatible, quitar o renombrar no.
 */
public record LowStockMessage(
        String eventId,
        Long productId,
        String sku,
        String productName,
        Integer stock,
        Integer threshold,
        Instant occurredAt) {

    public static LowStockMessage from(LowStockDetectedEvent e) {
        return new LowStockMessage(UUID.randomUUID().toString(), e.productId(), e.sku(), e.productName(), e.stock(),
                e.threshold(), e.occurredAt());
    }
}
