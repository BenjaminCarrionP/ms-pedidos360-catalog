package cl.duoc.pedidos360.catalog.repository;

import cl.duoc.pedidos360.catalog.model.Product;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;

public interface ProductRepository extends JpaRepository<Product, Long> {

    /**
     * Lee el producto bloqueando su fila (SELECT ... FOR UPDATE) hasta el commit. Así dos movimientos de stock
     * simultáneos sobre el mismo producto se ejecutan uno después del otro y ninguno pisa al otro.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select p from Product p where p.id = :id")
    Optional<Product> findByIdForUpdate(@Param("id") Long id);

    boolean existsBySkuIgnoreCase(String sku);

    boolean existsBySkuIgnoreCaseAndIdNot(String sku, Long id);

    List<Product> findAllByOrderByNameAsc();

    List<Product> findByActiveTrueOrderByNameAsc();

    long countByActiveTrue();

    long countByStockLessThanEqual(int threshold);
}
