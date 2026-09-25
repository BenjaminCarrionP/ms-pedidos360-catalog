package cl.duoc.pedidos360.catalog.web;

import cl.duoc.pedidos360.catalog.dto.CatalogSummary;
import cl.duoc.pedidos360.catalog.dto.ProductRequest;
import cl.duoc.pedidos360.catalog.dto.StockAdjustRequest;
import cl.duoc.pedidos360.catalog.dto.StockMovementRequest;
import cl.duoc.pedidos360.catalog.model.Product;
import cl.duoc.pedidos360.catalog.service.ProductService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/catalog")
public class ProductController {

    private final ProductService service;

    public ProductController(ProductService service) {
        this.service = service;
    }

    @GetMapping("/products")
    public List<Product> list(@RequestParam(defaultValue = "false") boolean onlyActive) {
        return service.findAll(onlyActive);
    }

    @GetMapping("/products/{id}")
    public Product get(@PathVariable Long id) {
        return service.findById(id);
    }

    @PostMapping("/products")
    @ResponseStatus(HttpStatus.CREATED)
    public Product create(@Valid @RequestBody ProductRequest request) {
        return service.create(request);
    }

    @PutMapping("/products/{id}")
    public Product update(@PathVariable Long id, @Valid @RequestBody ProductRequest request) {
        return service.update(id, request);
    }

    @DeleteMapping("/products/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@PathVariable Long id) {
        service.delete(id);
    }

    @PatchMapping("/products/{id}/stock")
    public Product adjustStock(@PathVariable Long id, @Valid @RequestBody StockAdjustRequest request) {
        return service.adjustStock(id, request.delta());
    }

    /** Uso interno (orders): descuenta stock al aceptar un pedido. */
    @PostMapping("/stock/decrease")
    public List<Product> decrease(@Valid @RequestBody StockMovementRequest request) {
        return service.decrease(request);
    }

    /** Uso interno (orders): repone stock al cancelar un pedido ya aceptado. */
    @PostMapping("/stock/increase")
    public List<Product> increase(@Valid @RequestBody StockMovementRequest request) {
        return service.increase(request);
    }

    @GetMapping("/summary")
    public CatalogSummary summary() {
        return service.summary();
    }
}
