package cl.duoc.pedidos360.catalog.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.util.List;

/** Movimiento de stock en lote, usado por orders al aceptar o cancelar un pedido. */
public record StockMovementRequest(@NotEmpty List<@Valid Item> items) {

    public record Item(@NotNull Long productId, @NotNull @Positive Integer quantity) {
    }
}
