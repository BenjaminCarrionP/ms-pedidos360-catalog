package cl.duoc.pedidos360.catalog;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;

import static org.hamcrest.Matchers.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

// Cada contexto usa su propia base H2 limpia para que los IDs sean predecibles.
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:${random.uuid};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
        "spring.jpa.hibernate.ddl-auto=create-drop"})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class ProductControllerTests {

    @Autowired
    MockMvc mvc;

    @Test
    void listaProductosSembrados() throws Exception {
        mvc.perform(get("/api/catalog/products"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(6)))
                .andExpect(jsonPath("$[0].sku", notNullValue()));
    }

    @Test
    void creaProductoYRechazaSkuDuplicado() throws Exception {
        String body = """
                {"sku":"NEW-100","name":"Producto nuevo","price":1000,"stock":10}
                """;
        mvc.perform(post("/api/catalog/products").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.id", notNullValue()))
                .andExpect(jsonPath("$.active", is(true)));

        mvc.perform(post("/api/catalog/products").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.message", containsString("SKU")));
    }

    @Test
    void validaCamposObligatorios() throws Exception {
        mvc.perform(post("/api/catalog/products").contentType(MediaType.APPLICATION_JSON).content("{\"sku\":\"\"}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void productoInexistenteDevuelve404() throws Exception {
        mvc.perform(get("/api/catalog/products/9999"))
                .andExpect(status().isNotFound());
    }

    @Test
    void descuentoDeStockEsAtomico() throws Exception {
        // Producto 1 tiene 40 unidades, producto 6 tiene 2: pedir 3 del 6 debe fallar sin tocar el 1.
        String body = """
                {"items":[{"productId":1,"quantity":5},{"productId":6,"quantity":3}]}
                """;
        mvc.perform(post("/api/catalog/stock/decrease").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.message", containsString("Stock insuficiente")));

        mvc.perform(get("/api/catalog/products/1"))
                .andExpect(jsonPath("$.stock", is(40)));

        mvc.perform(post("/api/catalog/stock/decrease").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"items\":[{\"productId\":1,\"quantity\":5}]}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].stock", is(35)));
    }

    @Test
    void ajusteManualNoPermiteStockNegativo() throws Exception {
        mvc.perform(patch("/api/catalog/products/6/stock").contentType(MediaType.APPLICATION_JSON).content("{\"delta\":-10}"))
                .andExpect(status().isConflict());
        mvc.perform(patch("/api/catalog/products/6/stock").contentType(MediaType.APPLICATION_JSON).content("{\"delta\":8}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.stock", is(10)));
    }
}
