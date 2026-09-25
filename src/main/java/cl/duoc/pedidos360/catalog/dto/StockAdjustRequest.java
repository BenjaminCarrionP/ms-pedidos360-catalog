package cl.duoc.pedidos360.catalog.dto;

import jakarta.validation.constraints.NotNull;

/** Ajuste manual de stock: delta positivo suma, negativo resta. */
public record StockAdjustRequest(@NotNull Integer delta, String reason) {
}
