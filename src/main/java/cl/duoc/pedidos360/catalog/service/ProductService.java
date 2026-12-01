package cl.duoc.pedidos360.catalog.service;

import cl.duoc.pedidos360.catalog.dto.CatalogSummary;
import cl.duoc.pedidos360.catalog.dto.ProductRequest;
import cl.duoc.pedidos360.catalog.dto.StockMovementRequest;
import cl.duoc.pedidos360.catalog.event.LowStockDetectedEvent;
import cl.duoc.pedidos360.catalog.event.RequestActor;
import cl.duoc.pedidos360.catalog.event.StockChangedEvent;
import cl.duoc.pedidos360.catalog.event.StockChangedEvent.Reason;
import cl.duoc.pedidos360.catalog.exception.BusinessRuleException;
import cl.duoc.pedidos360.catalog.exception.NotFoundException;
import cl.duoc.pedidos360.catalog.model.Product;
import cl.duoc.pedidos360.catalog.repository.ProductRepository;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

@Service
public class ProductService {

    public static final int LOW_STOCK_THRESHOLD = 5;

    private final ProductRepository repository;
    private final ApplicationEventPublisher events;

    /**
     * {@code events} es el publicador de eventos de Spring: el servicio solo anuncia "quedó poco stock";
     * la capa de mensajería lo envía a RabbitMQ después del commit.
     */
    public ProductService(ProductRepository repository, ApplicationEventPublisher events) {
        this.repository = repository;
        this.events = events;
    }

    @Transactional(readOnly = true)
    public List<Product> findAll(boolean onlyActive) {
        return onlyActive ? repository.findByActiveTrueOrderByNameAsc() : repository.findAllByOrderByNameAsc();
    }

    @Transactional(readOnly = true)
    public Product findById(Long id) {
        return repository.findById(id)
                .orElseThrow(() -> new NotFoundException("Producto " + id + " no existe"));
    }

    @Transactional
    public Product create(ProductRequest request) {
        if (repository.existsBySkuIgnoreCase(request.sku().trim())) {
            throw new BusinessRuleException("Ya existe un producto con SKU " + request.sku());
        }
        Product product = new Product();
        apply(product, request);
        Product saved = repository.save(product);
        announceStockChange(saved, null, Reason.PRODUCTO_CREADO);
        return saved;
    }

    @Transactional
    public Product update(Long id, ProductRequest request) {
        Product product = findById(id);
        if (repository.existsBySkuIgnoreCaseAndIdNot(request.sku().trim(), id)) {
            throw new BusinessRuleException("Ya existe otro producto con SKU " + request.sku());
        }
        Integer previousStock = product.getStock();
        apply(product, request);
        Product saved = repository.save(product);
        announceStockChange(saved, previousStock, Reason.PRODUCTO_ACTUALIZADO);
        return saved;
    }

    @Transactional
    public void delete(Long id) {
        Product product = findById(id);
        repository.delete(product);
        announceStockChange(product, product.getStock(), Reason.PRODUCTO_ELIMINADO);
    }

    @Transactional
    public Product adjustStock(Long id, int delta) {
        Product product = findForUpdate(id);
        int newStock = product.getStock() + delta;
        if (newStock < 0) {
            throw new BusinessRuleException("El stock de " + product.getName() + " no puede quedar negativo (actual: "
                    + product.getStock() + ", ajuste: " + delta + ")");
        }
        int previousStock = product.getStock();
        product.setStock(newStock);
        Product saved = repository.save(product);
        announceStockChange(saved, previousStock, Reason.AJUSTE_MANUAL);
        if (delta < 0) {
            announceIfLowStock(saved);
        }
        return saved;
    }

    /**
     * Descuenta stock de varios productos de forma atómica: si alguno no alcanza,
     * la transacción completa se revierte y no se descuenta nada.
     * Cada producto se bloquea hasta el commit, siempre en orden de id (ver {@link #inLockOrder}).
     */
    @Transactional
    public List<Product> decrease(StockMovementRequest request) {
        return inLockOrder(request).map(item -> {
            Product product = findForUpdate(item.productId());
            if (!product.getActive()) {
                throw new BusinessRuleException("El producto " + product.getName() + " está inactivo");
            }
            if (product.getStock() < item.quantity()) {
                throw new BusinessRuleException("Stock insuficiente para " + product.getName() + ": disponible "
                        + product.getStock() + ", solicitado " + item.quantity());
            }
            int previousStock = product.getStock();
            product.setStock(previousStock - item.quantity());
            Product saved = repository.save(product);
            announceStockChange(saved, previousStock, Reason.VENTA);
            announceIfLowStock(saved);
            return saved;
        }).toList();
    }

    /** Devuelve stock (por ejemplo, al cancelar un pedido ya aceptado). */
    @Transactional
    public List<Product> increase(StockMovementRequest request) {
        return inLockOrder(request).map(item -> {
            Product product = findForUpdate(item.productId());
            int previousStock = product.getStock();
            product.setStock(previousStock + item.quantity());
            Product saved = repository.save(product);
            announceStockChange(saved, previousStock, Reason.REPOSICION);
            return saved;
        }).toList();
    }

    /**
     * Los productos de un movimiento se bloquean siempre en el mismo orden (por id). Si un pedido bloqueara
     * 1 y luego 2 mientras otro bloquea 2 y luego 1, cada uno esperaría al otro para siempre (deadlock).
     */
    private static Stream<StockMovementRequest.Item> inLockOrder(StockMovementRequest request) {
        return request.items().stream().sorted(Comparator.comparing(StockMovementRequest.Item::productId));
    }

    private Product findForUpdate(Long id) {
        return repository.findByIdForUpdate(id)
                .orElseThrow(() -> new NotFoundException("Producto " + id + " no existe"));
    }

    @Transactional(readOnly = true)
    public CatalogSummary summary() {
        return new CatalogSummary(
                repository.count(),
                repository.countByActiveTrue(),
                repository.countByStockLessThanEqual(LOW_STOCK_THRESHOLD),
                LOW_STOCK_THRESHOLD);
    }

    /** Una salida de stock que deja el producto en el umbral o por debajo genera una alerta para los operadores. */
    private void announceIfLowStock(Product product) {
        if (product.getStock() <= LOW_STOCK_THRESHOLD) {
            events.publishEvent(LowStockDetectedEvent.of(product, LOW_STOCK_THRESHOLD));
        }
    }

    /**
     * Todo cambio de inventario se anuncia como evento de dominio. La capa de streaming lo publica en Kafka
     * (tópico compactado por producto) después del commit: reportería y auditoría lo consumen en tiempo real.
     */
    private void announceStockChange(Product product, Integer previousStock, Reason reason) {
        events.publishEvent(StockChangedEvent.of(product, previousStock, reason, LOW_STOCK_THRESHOLD,
                RequestActor.current()));
    }

    private void apply(Product product, ProductRequest request) {
        product.setSku(request.sku().trim().toUpperCase());
        product.setName(request.name().trim());
        product.setDescription(request.description());
        product.setPrice(request.price());
        product.setStock(request.stock());
        product.setActive(request.active() == null || request.active());
    }
}
