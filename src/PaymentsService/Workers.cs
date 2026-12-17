using System.Text;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace VyshMarket.PaymentsService;

public sealed class OrderCreatedConsumer(IServiceScopeFactory scopes, IOptions<RabbitMqOptions> opts, ILogger<OrderCreatedConsumer> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                using var conn = Mq.Connect(opts.Value);
                using var ch = conn.CreateModel();
                Mq.Setup(ch);

                var consumer = new AsyncEventingBasicConsumer(ch);
                consumer.Received += async (_, ea) =>
                {
                    try
                    {
                        var json = Encoding.UTF8.GetString(ea.Body.ToArray());
                        var evt = JsonSerializer.Deserialize<OrderCreatedEvent>(json);
                        if (evt is not null)
                        {
                            var msgId = Guid.TryParse(ea.BasicProperties?.MessageId, out var id) ? id : evt.EventId;
                            using var scope = scopes.CreateScope();
                            var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();
                            if (!await db.InboxMessages.AnyAsync(x => x.MessageId == msgId, ct))
                            {
                                db.InboxMessages.Add(new InboxMessage { MessageId = msgId, EventType = nameof(OrderCreatedEvent), Payload = json, ReceivedAtUtc = DateTime.UtcNow });
                                try { await db.SaveChangesAsync(ct); }
                                catch (DbUpdateException ex) when (ex.InnerException is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation }) { }
                            }
                        }
                        ch.BasicAck(ea.DeliveryTag, false);
                    }
                    catch (Exception ex) { log.LogError(ex, "Inbox save error"); ch.BasicNack(ea.DeliveryTag, false, true); }
                };

                ch.BasicConsume(Mq.OrderCreatedQueue, autoAck: false, consumer);
                await Task.Delay(Timeout.Infinite, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
            catch (Exception ex) { log.LogError(ex, "Payments Consumer error"); await Task.Delay(2000, ct); }
        }
    }
}

public sealed class InboxProcessor(IServiceScopeFactory scopes, ILogger<InboxProcessor> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                using var scope = scopes.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();
                var pending = await db.InboxMessages.Where(x => x.ProcessedAtUtc == null).OrderBy(x => x.ReceivedAtUtc).Take(20).ToListAsync(ct);
                if (pending.Count == 0) { await Task.Delay(200, ct); continue; }

                foreach (var item in pending)
                {
                    var evt = JsonSerializer.Deserialize<OrderCreatedEvent>(item.Payload);
                    await using var tx = await db.Database.BeginTransactionAsync(ct);
                    var msg = await db.InboxMessages.FirstAsync(x => x.MessageId == item.MessageId, ct);
                    if (msg.ProcessedAtUtc is not null) { await tx.CommitAsync(ct); continue; }

                    var (outcome, reason) = evt is null
                        ? (PaymentOutcome.Failed, "Invalid payload")
                        : !await db.Accounts.AnyAsync(x => x.UserId == evt.UserId, ct)
                            ? (PaymentOutcome.Failed, "Account not found")
                            : await db.Accounts.Where(x => x.UserId == evt.UserId && x.Balance >= evt.Amount)
                                .ExecuteUpdateAsync(s => s.SetProperty(x => x.Balance, x => x.Balance - evt.Amount).SetProperty(x => x.UpdatedAtUtc, DateTime.UtcNow), ct) == 1
                                ? (PaymentOutcome.Succeeded, "Debited")
                                : (PaymentOutcome.Failed, "Insufficient funds");

                    if (evt is not null)
                    {
                        var resId = Guid.NewGuid();
                        db.OutboxMessages.Add(new OutboxMessage
                        {
                            Id = resId,
                            EventType = nameof(PaymentResultEvent),
                            Payload = JsonSerializer.Serialize(new PaymentResultEvent(resId, evt.OrderId, evt.UserId, evt.Amount, outcome, reason, DateTime.UtcNow)),
                            OccurredAtUtc = DateTime.UtcNow
                        });
                    }
                    msg.ProcessedAtUtc = DateTime.UtcNow;
                    await db.SaveChangesAsync(ct);
                    await tx.CommitAsync(ct);
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
            catch (Exception ex) { log.LogError(ex, "Inbox processor error"); await Task.Delay(1000, ct); }
        }
    }
}

public sealed class OutboxPublisher(IServiceScopeFactory scopes, IOptions<RabbitMqOptions> opts, ILogger<OutboxPublisher> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                using var conn = Mq.Connect(opts.Value);
                using var ch = conn.CreateModel();
                Mq.Setup(ch);

                while (!ct.IsCancellationRequested)
                {
                    using var scope = scopes.CreateScope();
                    var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();
                    var batch = await db.OutboxMessages.Where(x => x.PublishedAtUtc == null).OrderBy(x => x.OccurredAtUtc).Take(20).ToListAsync(ct);
                    if (batch.Count == 0) { await Task.Delay(300, ct); continue; }

                    foreach (var m in batch)
                    {
                        Mq.Publish(ch, Mq.PaymentsExchange, Mq.PaymentResultKey, m.Id.ToString(), m.Payload);
                        m.PublishedAtUtc = DateTime.UtcNow;
                    }
                    await db.SaveChangesAsync(ct);
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
            catch (Exception ex) { log.LogError(ex, "Payments Outbox error"); await Task.Delay(2000, ct); }
        }
    }
}