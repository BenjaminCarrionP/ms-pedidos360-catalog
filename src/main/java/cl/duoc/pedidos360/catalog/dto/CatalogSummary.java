package cl.duoc.pedidos360.catalog.dto;

public record CatalogSummary(long totalProducts, long activeProducts, long lowStockProducts, int lowStockThreshold) {
}
