# ВышМаркет — КПО ДЗ №4

Асинхронная микросервисная система на **C# / .NET 8**: **API Gateway (YARP)**, **Orders Service**, **Payments Service**, **PostgreSQL** и **RabbitMQ**.

## Запуск

Убедитесь, что Docker Desktop запущен, перейдите в папку `VyshMarket` и выполните:

```bash
docker compose up --build -d
API Gateway + Swagger: http://localhost:8080/swagger

Orders Service: http://localhost:5001/swagger

Payments Service: http://localhost:5002/swagger

RabbitMQ UI: http://localhost:15672 (guest / guest)

Остановка: docker compose down (с удалением БД: docker compose down -v)
```
Сценарий взаимодействия
```bash
Клиент отправляет POST /api/orders через API Gateway в Orders Service.

Orders Service в одной транзакции сохраняет заказ (NEW) и событие OrderCreatedEvent в outbox_messages.

OutboxPublisher отправляет событие в RabbitMQ (order.created).

Payments Service (OrderCreatedConsumer) сохраняет сообщение в inbox_messages с уникальным MessageId.

InboxProcessor в транзакции проверяет ProcessedAtUtc, списывает сумму (если счёт есть и хватает средств) и пишет PaymentResultEvent в outbox_messages.

OutboxPublisher публикует результат (payment.result), а PaymentResultConsumer в Orders Service обновляет статус заказа: FINISHED (успех) или CANCELLED (нет счёта / недостаточно средств).
```
Паттерны отказоустойчивости
```bash
Transactional Outbox — бизнес-данные и событие пишутся в одной локальной транзакции, поэтому сообщения не теряются при сбоях (доставка at-least-once).

Transactional Inbox и идемпотентность (effectively exactly once) — дедупликация по MessageId и проверка ProcessedAtUtc гарантируют однократное списание даже при повторной доставке. В Orders Service статус меняется только из NEW.

Защита баланса — пополнение и списание выполняются атомарным SQL (ExecuteUpdateAsync) с условием Balance >= Amount, что исключает гонки и уход баланса в минус при параллельных запросах.
```
## Использование ИИ

ИИ использовался исключительно в качестве консультанта по функционалу и архитектуре: для уточнения деталей работы паттернов (Transactional Outbox/Inbox, идемпотентность, защита баланса при параллельных запросах), а также для помощи с разбором отдельных ошибок при сборке и запуске.
