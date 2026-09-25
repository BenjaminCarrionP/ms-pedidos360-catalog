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

## Ejecutar en local

Requiere JDK 21. Sin perfil usa H2 en memoria (modo PostgreSQL).

```bash
./mvnw spring-boot:run
```

En la nube: `SPRING_PROFILES_ACTIVE=postgres` con `DB_URL`, `DB_USERNAME` y `DB_PASSWORD`
(ver `application-postgres.properties`).

## Pruebas

```bash
./mvnw test
```

`ProductControllerTests` (6): listado, creación y SKU duplicado, validación, 404, descuento atómico
(si un producto no alcanza, no se descuenta ninguno) y ajuste que no permite stock negativo.
