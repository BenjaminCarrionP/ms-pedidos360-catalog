package cl.duoc.pedidos360.catalog;

import cl.duoc.pedidos360.catalog.messaging.contract.LowStockMessage;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import java.net.ConnectException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Publicación del evento de stock bajo. Productos sembrados: 1 = CAF-001 (stock 40), 2 = TE-002 (25),
 * 4 = LEC-004 (4). El umbral de stock bajo es 5.
 */
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:${random.uuid};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
        "spring.jpa.hibernate.ddl-auto=create-drop"})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class LowStockMessagingTests {

    static final long ASYNC_TIMEOUT_MS = 3000;

    @Autowired
    MockMvc mvc;

    @MockitoBean
    RabbitTemplate rabbit;

    private ResultActions ajustar(int id, int delta) throws Exception {
        return mvc.perform(patch("/api/catalog/products/" + id + "/stock").contentType(MediaType.APPLICATION_JSON)
                .content("{\"delta\":" + delta + "}"));
    }

    private ResultActions descontar(String items) throws Exception {
        return mvc.perform(post("/api/catalog/stock/decrease").contentType(MediaType.APPLICATION_JSON)
                .content("{\"items\":" + items + "}"));
    }

    private LowStockMessage alertaPublicada() {
        ArgumentCaptor<Object> payload = ArgumentCaptor.forClass(Object.class);
        verify(rabbit, timeout(ASYNC_TIMEOUT_MS)).convertAndSend(eq("pedidos360.eventos"), eq("catalogo.stock.bajo"),
                payload.capture(), any(MessagePostProcessor.class), any(CorrelationData.class));
        return (LowStockMessage) payload.getValue();
    }

    private void verificarQueNoSePublico() {
        verify(rabbit, after(500).never()).convertAndSend(anyString(), anyString(), any(Object.class),
                any(MessagePostProcessor.class), any(CorrelationData.class));
    }

    @Test
    void ajusteQueDejaElStockEnElUmbralPublicaLaAlerta() throws Exception {
        ajustar(1, -36).andExpect(status().isOk()).andExpect(jsonPath("$.stock", is(4)));

        LowStockMessage alerta = alertaPublicada();
        assertThat(alerta.sku()).isEqualTo("CAF-001");
        assertThat(alerta.stock()).isEqualTo(4);
        assertThat(alerta.threshold()).isEqualTo(5);
        assertThat(alerta.eventId()).isNotBlank();
    }

    @Test
    void ajusteQueNoBajaDelUmbralNoPublica() throws Exception {
        ajustar(1, -1).andExpect(status().isOk());

        verificarQueNoSePublico();
    }

    @Test
    void reponerStockNoPublicaAunqueSigaBajo() throws Exception {
        ajustar(4, 1).andExpect(status().isOk()).andExpect(jsonPath("$.stock", is(5)));

        verificarQueNoSePublico();
    }

    @Test
    void descuentoRevertidoNoPublicaAlertas() throws Exception {
        descontar("[{\"productId\":1,\"quantity\":38},{\"productId\":2,\"quantity\":999}]")
                .andExpect(status().isConflict());

        verificarQueNoSePublico();
    }

    @Test
    void descuentoConfirmadoPublicaLaAlerta() throws Exception {
        descontar("[{\"productId\":1,\"quantity\":40}]").andExpect(status().isOk());

        LowStockMessage alerta = alertaPublicada();
        assertThat(alerta.stock()).isZero();
    }

    @Test
    void conRabbitMqCaidoElAjusteDeStockFuncionaIgual() throws Exception {
        doThrow(new AmqpConnectException(new ConnectException("Connection refused")))
                .when(rabbit).convertAndSend(anyString(), anyString(), any(Object.class),
                        any(MessagePostProcessor.class), any(CorrelationData.class));

        ajustar(1, -38).andExpect(status().isOk()).andExpect(jsonPath("$.stock", is(2)));

        verify(rabbit, timeout(ASYNC_TIMEOUT_MS)).convertAndSend(anyString(), anyString(), any(Object.class),
                any(MessagePostProcessor.class), any(CorrelationData.class));
    }
}
