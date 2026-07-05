# Payment Service

Сервис платежей с идемпотентностью, конкурентным списанием и Transactional Outbox.

## API

| Метод | Путь | Описание |
|---|---|---|
| POST | `/payments` | Создать платёж. Требует заголовок `Idempotency-Key` (UUID) |
| POST | `/payments/{id}/capture` | Списать (капture) авторизованный платёж |
| POST | `/payments/{id}/refund` | Отменить/вернуть платёж |

Пример:

```bash
curl -X POST http://localhost:8080/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: 6f9619ff-8b86-d011-b42d-00cf4fc964ff" \
  -d '{"amount": 25.00, "currency": "USD"}'
```

Повторный запрос с тем же `Idempotency-Key` вернёт тот же платёж, не создавая дубликат.

## State machine

```
CREATED → AUTHORIZED → CAPTURED → SETTLED
                ↓            ↓
            CANCELLED     REFUNDED
```

## Идемпотентность и конкурентность

- `Idempotency-Key` хранится в БД с `UNIQUE`-констрейнтом; при гонке параллельных запросов побеждает первая вставка, остальные читают уже созданный платёж.
- Обновления платежа защищены оптимистичной блокировкой (`@Version`).
- Денежные суммы — `BigDecimal` с фиксированным масштабом (2 знака), без `double`.

## Тесты

```bash
mvn test
```

- Юнит-тесты + интеграционные + нагрузочные

## Запуск локально

```bash
docker compose up -d   # Postgres + Kafka
mvn spring-boot:run
```
