package cl.duoc.pedidos360.catalog.streaming;

import cl.duoc.pedidos360.catalog.event.StockChangedEvent;
import cl.duoc.pedidos360.catalog.streaming.config.StreamingProperties;
import cl.duoc.pedidos360.catalog.streaming.contract.EventHeaders;
import cl.duoc.pedidos360.catalog.streaming.contract.StockEventMessage;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

/**
 * Productor Kafka del catálogo: publica cada cambio de inventario en pedidos360.inventario.stock.
 * <ul>
 *   <li><b>key = productId</b>: todos los eventos de un producto van a la misma partición (orden garantizado)
 *   y la compactación conserva el último estado de cada producto;</li>
 *   <li><b>producto eliminado = tombstone</b> (valor null): en un tópico compactado es la forma de decir "esta
 *   key ya no existe"; el tipo de evento y el usuario viajan en los headers;</li>
 *   <li>se ejecuta <b>después del commit</b> y en otro hilo: si la transacción se revierte no se publica nada, y
 *   si Kafka no está disponible el error se registra sin afectar la operación del usuario (igual que RabbitMQ).</li>
 * </ul>
 */
@Component
@ConditionalOnProperty(name = "pedidos360.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class StockEventProducer {

    private static final Logger log = LoggerFactory.getLogger(StockEventProducer.class);

    private final KafkaTemplate<String, Object> kafka;
    private final StreamingProperties props;

    public StockEventProducer(KafkaTemplate<String, Object> kafka, StreamingProperties props) {
        this.kafka = kafka;
        this.props = props;
    }

    @Async
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onStockChanged(StockChangedEvent event) {
        publish(StockEventMessage.from(event), event.isDeletion());
    }

    /** Publica un evento; si es una eliminación, envía un tombstone con los datos en los headers. */
    public CompletableFuture<?> publish(StockEventMessage message, boolean tombstone) {
        String key = String.valueOf(message.productId());
        ProducerRecord<String, Object> record =
                new ProducerRecord<>(props.inventoryTopic(), key, tombstone ? null : message);
        header(record, EventHeaders.EVENT_ID, message.eventId());
        header(record, EventHeaders.EVENT_TYPE, message.eventType());
        header(record, EventHeaders.SOURCE, message.source());
        header(record, EventHeaders.ACTOR, message.actor());
        header(record, EventHeaders.SCHEMA_VERSION, String.valueOf(message.schemaVersion()));
        try {
            return kafka.send(record).whenComplete((result, ex) -> {
                if (ex == null) {
                    var meta = result.getRecordMetadata();
                    log.info("[KAFKA PUBLICADO] {} producto #{} {} -> {}-{}@{} eventId={}", message.eventType(),
                            key, tombstone ? "(tombstone)" : "stock=" + message.stock(), meta.topic(),
                            meta.partition(), meta.offset(), message.eventId());
                } else {
                    log.error("[KAFKA NO PUBLICADO] {} producto #{} eventId={}: {}", message.eventType(), key,
                            message.eventId(), ex.getMessage());
                }
            });
        } catch (RuntimeException ex) {
            // Sin metadata del clúster en max.block.ms (brokers caídos): el cambio de stock ya está guardado.
            log.error("[KAFKA NO PUBLICADO] {} producto #{} eventId={}: {}", message.eventType(), key,
                    message.eventId(), ex.getMessage());
            return CompletableFuture.failedFuture(ex);
        }
    }

    private static void header(ProducerRecord<String, Object> record, String name, String value) {
        if (value != null) {
            record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
        }
    }
}
