package cl.duoc.pedidos360.catalog.streaming.contract;

import cl.duoc.pedidos360.catalog.event.StockChangedEvent;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Evento publicado en pedidos360.inventario.stock (key = productId). Es el contrato con los consumidores
 * (ms-pedidos360-reporting y ms-pedidos360-audit): agregar campos es compatible, quitar o renombrar no
 * (si fuera necesario, se sube {@code schemaVersion}).
 * <p>
 * El tópico es <b>compactado</b>: Kafka conserva al menos el último evento de cada producto, de modo que el
 * tópico es también la foto actual del inventario. Por eso cada evento trae el estado completo del producto y
 * no solo la diferencia. Un producto eliminado se publica como <i>tombstone</i> (valor null) y sus datos viajan
 * en los headers.
 *
 * @param eventId           identificador único: los consumidores lo usan para no procesar dos veces (idempotencia)
 * @param eventType         motivo del cambio (VENTA, REPOSICION, AJUSTE_MANUAL, PRODUCTO_CREADO...)
 * @param previousStock     stock antes del cambio (null si el producto es nuevo)
 * @param delta             stock - previousStock: lo que entró (+) o salió (-)
 * @param lowStock          stock en el umbral o por debajo: reportería lo muestra como alerta
 * @param actor             usuario que originó el cambio o "sistema"
 * @param source            microservicio que emitió el evento
 * @param occurredAt        cuándo ocurrió el cambio (UTC); permite medir la latencia de punta a punta
 */
public record StockEventMessage(
        int schemaVersion,
        String eventId,
        String eventType,
        Long productId,
        String sku,
        String productName,
        BigDecimal price,
        boolean active,
        Integer previousStock,
        Integer stock,
        Integer delta,
        boolean lowStock,
        int lowStockThreshold,
        String actor,
        String source,
        Instant occurredAt) {

    public static final int SCHEMA_VERSION = 1;
    public static final String SOURCE = "ms-pedidos360-catalog";

    public static StockEventMessage from(StockChangedEvent e) {
        Integer delta = e.previousStock() == null ? e.stock() : e.stock() - e.previousStock();
        return new StockEventMessage(SCHEMA_VERSION, UUID.randomUUID().toString(), e.reason().name(), e.productId(),
                e.sku(), e.productName(), e.price(), e.active(), e.previousStock(), e.stock(), delta,
                e.stock() <= e.lowStockThreshold(), e.lowStockThreshold(), e.actor(), SOURCE, e.occurredAt());
    }
}
