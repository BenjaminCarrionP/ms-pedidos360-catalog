package cl.duoc.pedidos360.catalog.event;

import cl.duoc.pedidos360.catalog.model.Product;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Evento de dominio: cambió el estado de inventario de un producto (alta, edición, ajuste, venta, reposición o
 * eliminación). Lo publica {@code ProductService} con el mecanismo de eventos de Spring, sin saber nada de Kafka:
 * la capa de streaming lo reenvía al tópico pedidos360.inventario.stock solo si la transacción se confirmó.
 *
 * @param previousStock stock antes del cambio (null en un producto nuevo)
 * @param actor         usuario que originó el cambio (header X-User-Name del BFF) o "sistema"
 */
public record StockChangedEvent(
        Long productId,
        String sku,
        String productName,
        BigDecimal price,
        boolean active,
        Integer previousStock,
        Integer stock,
        Reason reason,
        int lowStockThreshold,
        String actor,
        Instant occurredAt) {

    /** Motivo del cambio: el consumidor lo usa para clasificar (reportería) y explicar (auditoría) el evento. */
    public enum Reason {
        PRODUCTO_CREADO,
        PRODUCTO_ACTUALIZADO,
        PRODUCTO_ELIMINADO,
        AJUSTE_MANUAL,
        /** Descuento al aceptar un pedido. */
        VENTA,
        /** Devolución de stock al cancelar un pedido ya aceptado. */
        REPOSICION,
        /** Foto del estado actual que catalog publica al arrancar (no es un cambio). */
        SINCRONIZACION
    }

    public static StockChangedEvent of(Product product, Integer previousStock, Reason reason, int threshold,
                                       String actor) {
        return new StockChangedEvent(product.getId(), product.getSku(), product.getName(), product.getPrice(),
                Boolean.TRUE.equals(product.getActive()), previousStock, product.getStock(), reason, threshold,
                actor, Instant.now());
    }

    public boolean isDeletion() {
        return reason == Reason.PRODUCTO_ELIMINADO;
    }
}
