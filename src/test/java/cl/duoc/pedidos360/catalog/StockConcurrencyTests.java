package cl.duoc.pedidos360.catalog;

import cl.duoc.pedidos360.catalog.dto.StockMovementRequest;
import cl.duoc.pedidos360.catalog.repository.ProductRepository;
import cl.duoc.pedidos360.catalog.service.ProductService;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Movimientos de stock simultáneos (varios pedidos aceptados a la vez). Ninguno debe perderse: si cada uno lee
 * el stock y lo escribe sin bloquear la fila, dos descuentos pueden dejar el mismo valor y el stock queda mal.
 * Productos sembrados: 1 = CAF-001 (stock 40), 2 = TE-002 (stock 25).
 */
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:${random.uuid};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
        "spring.jpa.hibernate.ddl-auto=create-drop"})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class StockConcurrencyTests {

    @Autowired
    ProductService service;

    @Autowired
    ProductRepository repository;

    @MockitoBean
    RabbitTemplate rabbit;

    private static StockMovementRequest movement(long... productIds) {
        return new StockMovementRequest(java.util.Arrays.stream(productIds)
                .mapToObj(id -> new StockMovementRequest.Item(id, 1)).toList());
    }

    /** Ejecuta las tareas todas a la vez y espera a que terminen (falla si alguna lanza una excepción). */
    private static void runConcurrently(List<Runnable> tasks) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(8);
        CountDownLatch start = new CountDownLatch(1);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (Runnable task : tasks) {
                futures.add(pool.submit(() -> {
                    start.await();
                    task.run();
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> f : futures) {
                f.get(20, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void descuentosSimultaneosNoPierdenActualizaciones() throws Exception {
        List<Runnable> tasks = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            tasks.add(() -> service.decrease(movement(1L)));
        }

        runConcurrently(tasks);

        assertThat(repository.findById(1L)).get().extracting(p -> p.getStock()).isEqualTo(20);
    }

    @Test
    void pedidosConLosMismosProductosEnDistintoOrdenNoSeBloqueanEntreSi() throws Exception {
        List<Runnable> tasks = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            boolean ascending = i % 2 == 0;
            tasks.add(() -> service.decrease(ascending ? movement(1L, 2L) : movement(2L, 1L)));
        }

        runConcurrently(tasks);

        assertThat(repository.findById(1L)).get().extracting(p -> p.getStock()).isEqualTo(30);
        assertThat(repository.findById(2L)).get().extracting(p -> p.getStock()).isEqualTo(15);
    }
}
