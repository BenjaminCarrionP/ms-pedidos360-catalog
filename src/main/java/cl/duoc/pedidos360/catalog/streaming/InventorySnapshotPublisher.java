package cl.duoc.pedidos360.catalog.streaming;

import cl.duoc.pedidos360.catalog.event.RequestActor;
import cl.duoc.pedidos360.catalog.event.StockChangedEvent;
import cl.duoc.pedidos360.catalog.event.StockChangedEvent.Reason;
import cl.duoc.pedidos360.catalog.repository.ProductRepository;
import cl.duoc.pedidos360.catalog.service.ProductService;
import cl.duoc.pedidos360.catalog.streaming.config.StreamingProperties;
import cl.duoc.pedidos360.catalog.streaming.contract.StockEventMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Async;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Al arrancar, publica el estado actual de cada producto (SINCRONIZACION) en el tópico compactado.
 * <p>
 * Así el tópico siempre contiene la foto completa del inventario, incluso de productos que se cargaron sin
 * eventos (datos semilla, migraciones): un consumidor nuevo lo lee desde el offset 0 y reconstruye el estado.
 * Publicar varias veces es inofensivo: la compactación deja solo el último evento por producto y los
 * consumidores tratan SINCRONIZACION como "este es el estado", no como un movimiento de stock.
 */
@Component
@ConditionalOnProperty(name = "pedidos360.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class InventorySnapshotPublisher {

    private static final Logger log = LoggerFactory.getLogger(InventorySnapshotPublisher.class);

    private final ProductRepository repository;
    private final StockEventProducer producer;
    private final StreamingProperties props;

    public InventorySnapshotPublisher(ProductRepository repository, StockEventProducer producer,
                                      StreamingProperties props) {
        this.repository = repository;
        this.producer = producer;
        this.props = props;
    }

    @Async
    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        if (props.snapshotOnStartup()) {
            publishSnapshot();
        }
    }

    /** Publica el estado actual de todos los productos (también se puede invocar a pedido). */
    public void publishSnapshot() {
        var products = repository.findAllByOrderByNameAsc();
        products.forEach(p -> producer.publish(StockEventMessage.from(StockChangedEvent.of(p, p.getStock(),
                Reason.SINCRONIZACION, ProductService.LOW_STOCK_THRESHOLD, RequestActor.SYSTEM)), false));
        log.info("[KAFKA] Foto de inventario enviada a {}: {} productos", props.inventoryTopic(), products.size());
    }
}
