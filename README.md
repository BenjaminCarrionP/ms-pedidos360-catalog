# ms-pedidos360-catalog

Microservicio de **catálogo** de Pedidos360 (DSY1107 · Desarrollo Cloud Native I): CRUD de productos,
precios y stock. Persiste en PostgreSQL (esquema `catalog`, tabla `products`). Solo lo llaman el BFF y
`ms-pedidos360-orders` por la red interna.

## API interna

| Método | Ruta | Descripción |
|---|---|---|
| GET | `/api/catalog/products?onlyActive=` | Lista de productos |
| GET | `/api/catalog/products/{id}` | Detalle |
| POST | `/api/catalog/products` | Crea (SKU único) |
| PUT | `/api/catalog/products/{id}` | Actualiza |
| DELETE | `/api/catalog/products/{id}` | Elimina |
| PATCH | `/api/catalog/products/{id}/stock` | Ajuste manual `{ "delta": ±n }` (nunca deja stock negativo) |
| POST | `/api/catalog/stock/decrease` | Uso de orders: descuenta varios productos de forma **atómica** |
| POST | `/api/catalog/stock/increase` | Uso de orders: repone stock al cancelar |
| GET | `/api/catalog/summary` | Totales y productos con stock bajo (≤ 5) |

Los endpoints de `/stock/*` no están expuestos en el BFF ni en el API Gateway.

Errores en JSON: 400 (validación), 404 (no existe), 409 (SKU duplicado, stock insuficiente).

Si la tabla está vacía al arrancar, se cargan 6 productos de ejemplo (`config/DataSeeder.java`).

## Mensajería (RabbitMQ)

Catalog es **productor**. Cuando una salida de stock (ajuste negativo o descuento al aceptar un pedido) deja
un producto con 5 unidades o menos, `ProductService` publica un evento de dominio de Spring
(`LowStockDetectedEvent`) y `LowStockMessageProducer` lo envía, después del commit, a `pedidos360.eventos`
(topic) con la clave `catalogo.stock.bajo`. Lo consume `ms-pedidos360-notifications`, que registra la alerta
para los operadores.

- Nombres en `application.yml` (`pedidos360.messaging`); configuración en `messaging/config/RabbitMessagingConfig`.
- Si el descuento se revierte, no hay alerta; si RabbitMQ no responde, el movimiento de stock no se ve afectado.
- Los mensajes que el broker no puede enrutar se registran y se guardan en `pedidos360.no-entregados.dlq`.

## Ejecutar en local

Requiere JDK 21. Sin perfil usa H2 en memoria (modo PostgreSQL).

```bash
./mvnw spring-boot:run
```

En la nube: `SPRING_PROFILES_ACTIVE=postgres` con `DB_URL`, `DB_USERNAME` y `DB_PASSWORD`
(ver `application-postgres.yml`), y `RABBITMQ_ADDRESSES`, `RABBITMQ_USERNAME` y `RABBITMQ_PASSWORD`
para el clúster RabbitMQ.

## Pruebas

```bash
./mvnw test
```

`ProductControllerTests` (6): listado, creación y SKU duplicado, validación, 404, descuento atómico
(si un producto no alcanza, no se descuenta ninguno) y ajuste que no permite stock negativo.

`LowStockMessagingTests` (6): alerta al quedar en el umbral, sin alerta al reponer o si no baja del umbral,
sin alerta si el descuento se revierte y stock intacto con el broker caído.

`StockConcurrencyTests` (2): 20 descuentos simultáneos sobre el mismo producto no pierden actualizaciones, y
dos pedidos con los mismos productos en distinto orden no se bloquean entre sí (deadlock).

## Concurrencia

Los movimientos de stock (ajuste, descuento y reposición) leen cada producto con `SELECT … FOR UPDATE`
(`ProductRepository.findByIdForUpdate`), siempre en orden de id para evitar bloqueos mutuos. Así dos pedidos
aceptados a la vez no se pisan el stock. Si la espera se agota, responde 409.
