package cl.duoc.pedidos360.catalog;

import cl.duoc.pedidos360.catalog.streaming.InventorySnapshotPublisher;
import cl.duoc.pedidos360.catalog.streaming.contract.EventHeaders;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Productor Kafka del catálogo contra un broker embebido: key, contenido JSON, headers, tombstone y orden por
 * partición. Productos sembrados: 1 = CAF-001 (stock 40), 4 = LEC-004 (stock 4). Umbral de stock bajo: 5.
 */
@SpringBootTest(properties = {
        "pedidos360.kafka.enabled=true",
        "pedidos360.kafka.snapshot-on-startup=false",
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.datasource.url=jdbc:h2:mem:${random.uuid};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
        "spring.jpa.hibernate.ddl-auto=create-drop"})
@EmbeddedKafka(partitions = 3, topics = StockEventStreamingTests.TOPIC)
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class StockEventStreamingTests {

    static final String TOPIC = "pedidos360.inventario.stock";

    @Autowired
    MockMvc mvc;

    @Autowired
    EmbeddedKafkaBroker broker;

    @Autowired
    InventorySnapshotPublisher snapshot;

    @MockitoBean
    RabbitTemplate rabbit;

    private final JsonMapper json = JsonMapper.builder().build();
    private Consumer<String, String> consumer;

    @BeforeEach
    void suscribir() {
        Map<String, Object> props = KafkaTestUtils.consumerProps(broker, "prueba-" + System.nanoTime(), false);
        props.put("auto.offset.reset", "latest");
        consumer = new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), new StringDeserializer())
                .createConsumer();
        broker.consumeFromAnEmbeddedTopic(consumer, TOPIC);
    }

    @AfterEach
    void cerrar() {
        consumer.close();
    }

    /**
     * Lee hasta tener {@code count} registros o agotar el plazo. Ignora los PRODUCTO_CREADO de los datos semilla,
     * que se publican de forma asíncrona al arrancar cada contexto de prueba.
     */
    private List<ConsumerRecord<String, String>> leer(int count) {
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 10_000;
        while (records.size() < count && System.currentTimeMillis() < deadline) {
            KafkaTestUtils.getRecords(consumer, Duration.ofMillis(500)).forEach(r -> {
                if (!"PRODUCTO_CREADO".equals(header(r, EventHeaders.EVENT_TYPE))) {
                    records.add(r);
                }
            });
        }
        // Un poco más de espera para detectar eventos de sobra.
        KafkaTestUtils.getRecords(consumer, Duration.ofMillis(300)).forEach(r -> {
            if (!"PRODUCTO_CREADO".equals(header(r, EventHeaders.EVENT_TYPE))) {
                records.add(r);
            }
        });
        return records;
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        var h = record.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    @Test
    void ajusteDeStockPublicaElEstadoCompletoConKeyProductoYUsuario() throws Exception {
        mvc.perform(patch("/api/catalog/products/4/stock").header("X-User-Name", "operador1")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"delta\":-1}"))
                .andExpect(status().isOk());

        ConsumerRecord<String, String> record = leer(1).getFirst();
        assertThat(record.key()).isEqualTo("4");
        JsonNode event = json.readTree(record.value());
        assertThat(event.get("eventType").asString()).isEqualTo("AJUSTE_MANUAL");
        assertThat(event.get("sku").asString()).isEqualTo("LEC-004");
        assertThat(event.get("previousStock").asInt()).isEqualTo(4);
        assertThat(event.get("stock").asInt()).isEqualTo(3);
        assertThat(event.get("delta").asInt()).isEqualTo(-1);
        assertThat(event.get("lowStock").asBoolean()).isTrue();
        assertThat(event.get("actor").asString()).isEqualTo("operador1");
        assertThat(event.get("schemaVersion").asInt()).isEqualTo(1);
        // Fecha ISO-8601 (no un número): el contrato es legible por cualquier consumidor.
        assertThat(Instant.parse(event.get("occurredAt").asString())).isBeforeOrEqualTo(Instant.now());
        // Sin headers de tipo Java: el consumidor usa su propio DTO.
        assertThat(record.headers().lastHeader("__TypeId__")).isNull();
        assertThat(header(record, EventHeaders.EVENT_TYPE)).isEqualTo("AJUSTE_MANUAL");
        assertThat(header(record, EventHeaders.EVENT_ID)).isEqualTo(event.get("eventId").asString());
        assertThat(header(record, EventHeaders.SOURCE)).isEqualTo("ms-pedidos360-catalog");
    }

    @Test
    void ventaDeVariosProductosPublicaUnEventoPorProductoSinUsuario() throws Exception {
        mvc.perform(post("/api/catalog/stock/decrease").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"items\":[{\"productId\":1,\"quantity\":2},{\"productId\":4,\"quantity\":1}]}"))
                .andExpect(status().isOk());

        List<ConsumerRecord<String, String>> records = leer(2);
        assertThat(records).extracting(ConsumerRecord::key).containsExactlyInAnyOrder("1", "4");
        for (ConsumerRecord<String, String> r : records) {
            JsonNode event = json.readTree(r.value());
            assertThat(event.get("eventType").asString()).isEqualTo("VENTA");
            assertThat(event.get("actor").asString()).isEqualTo("sistema");
        }
    }

    @Test
    void losEventosDeUnMismoProductoVanALaMismaParticionEnOrden() throws Exception {
        for (int delta : new int[]{-1, -2, 5}) {
            mvc.perform(patch("/api/catalog/products/1/stock").contentType(MediaType.APPLICATION_JSON)
                    .content("{\"delta\":" + delta + "}")).andExpect(status().isOk());
        }

        List<ConsumerRecord<String, String>> records = leer(3);
        assertThat(records).hasSize(3);
        assertThat(records).extracting(ConsumerRecord::partition).containsOnly(records.getFirst().partition());
        assertThat(records).extracting(ConsumerRecord::offset).isSorted();
        List<Integer> stocks = records.stream().map(r -> json.readTree(r.value()).get("stock").asInt()).toList();
        assertThat(stocks).containsExactly(39, 37, 42);
    }

    @Test
    void eliminarUnProductoPublicaUnTombstoneConLosDatosEnLosHeaders() throws Exception {
        mvc.perform(delete("/api/catalog/products/4").header("X-User-Name", "admin1"))
                .andExpect(status().isNoContent());

        ConsumerRecord<String, String> record = leer(1).getFirst();
        assertThat(record.key()).isEqualTo("4");
        assertThat(record.value()).isNull();
        assertThat(header(record, EventHeaders.EVENT_TYPE)).isEqualTo("PRODUCTO_ELIMINADO");
        assertThat(header(record, EventHeaders.ACTOR)).isEqualTo("admin1");
    }

    @Test
    void laFotoDeInventarioPublicaTodosLosProductos() {
        snapshot.publishSnapshot();

        List<ConsumerRecord<String, String>> records = leer(6);
        assertThat(records).hasSize(6);
        assertThat(records).allSatisfy(r ->
                assertThat(header(r, EventHeaders.EVENT_TYPE)).isEqualTo("SINCRONIZACION"));
    }
}
