package cl.duoc.pedidos360.catalog.config;

import cl.duoc.pedidos360.catalog.dto.ProductRequest;
import cl.duoc.pedidos360.catalog.repository.ProductRepository;
import cl.duoc.pedidos360.catalog.service.ProductService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.math.BigDecimal;
import java.util.List;

/** Carga productos de ejemplo si la tabla PRODUCTS está vacía. */
@Configuration
@ConditionalOnProperty(name = "catalog.seed", havingValue = "true", matchIfMissing = true)
public class DataSeeder {

    private static final Logger log = LoggerFactory.getLogger(DataSeeder.class);

    @Bean
    ApplicationRunner seedProducts(ProductRepository repository, ProductService service) {
        return args -> {
            if (repository.count() > 0) {
                return;
            }
            List.of(
                    new ProductRequest("CAF-001", "Café en grano 1kg", "Tueste medio, origen Colombia", new BigDecimal("12990"), 40, true),
                    new ProductRequest("TE-002", "Té verde 100 bolsitas", "Té verde natural", new BigDecimal("4990"), 25, true),
                    new ProductRequest("AZU-003", "Azúcar rubia 1kg", "Azúcar de caña", new BigDecimal("1890"), 60, true),
                    new ProductRequest("LEC-004", "Leche de almendras 1L", "Sin azúcar añadida", new BigDecimal("2590"), 4, true),
                    new ProductRequest("GAL-005", "Galletas de avena", "Paquete 300g", new BigDecimal("2190"), 15, true),
                    new ProductRequest("CHO-006", "Chocolate 70% cacao", "Barra 100g", new BigDecimal("3290"), 2, true)
            ).forEach(service::create);
            log.info("Catálogo inicial cargado con {} productos", repository.count());
        };
    }
}
