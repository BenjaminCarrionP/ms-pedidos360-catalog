package cl.duoc.pedidos360.catalog.messaging;

import cl.duoc.pedidos360.catalog.event.LowStockDetectedEvent;
import cl.duoc.pedidos360.catalog.messaging.config.MessagingProperties;
import cl.duoc.pedidos360.catalog.messaging.contract.LowStockMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

/**
 * Productor RabbitMQ del catálogo: publica en pedidos360.eventos (topic) con la clave catalogo.stock.bajo
 * cada vez que un movimiento deja un producto con poco stock.
 * <p>
 * Corre después del commit (si el descuento de stock se revierte, no hay alerta) y en otro hilo. Si RabbitMQ
 * no está disponible, el error se registra y el movimiento de stock no se ve afectado.
 */
@Component
public class LowStockMessageProducer {

    private static final Logger log = LoggerFactory.getLogger(LowStockMessageProducer.class);

    private final RabbitTemplate rabbit;
    private final MessagingProperties props;

    public LowStockMessageProducer(RabbitTemplate rabbit, MessagingProperties props) {
        this.rabbit = rabbit;
        this.props = props;
    }

    @Async
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onLowStock(LowStockDetectedEvent event) {
        LowStockMessage message = LowStockMessage.from(event);
        String exchange = props.exchanges().events();
        String routingKey = props.routingKeys().lowStock();
        try {
            rabbit.convertAndSend(exchange, routingKey, message, m -> {
                m.getMessageProperties().setMessageId(message.eventId());
                return m;
            }, new CorrelationData(message.eventId()));
            log.info("[PUBLICADO] {} ({}) stock={} {} --{}--> messageId={}", event.productName(), event.sku(),
                    event.stock(), exchange, routingKey, message.eventId());
        } catch (AmqpException ex) {
            log.error("[NO PUBLICADO] alerta de stock de {} {} --{}--: {}", event.sku(), exchange, routingKey,
                    ex.getMessage());
        }
    }
}
