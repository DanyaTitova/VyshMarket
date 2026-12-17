using System.Text;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace VyshMarket.OrdersService;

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
                    var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
                    var batch = await db.OutboxMessages.Where(x => x.PublishedAtUtc == null).OrderBy(x => x.OccurredAtUtc).Take(20).ToListAsync(ct);
                    if (batch.Count == 0) { await Task.Delay(300, ct); continue; }

                    foreach (var m in batch)
                    {
                        Mq.Publish(ch, Mq.OrdersExchange, Mq.OrderCreatedKey, m.Id.ToString(), m.Payload);
                        m.PublishedAtUtc = DateTime.UtcNow;
                    }
                    await db.SaveChangesAsync(ct);
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
            catch (Exception ex) { log.LogError(ex, "Orders Outbox error"); await Task.Delay(2000, ct); }
        }
    }
}

public sealed class PaymentResultConsumer(IServiceScopeFactory scopes, IOptions<RabbitMqOptions> opts, ILogger<PaymentResultConsumer> log) : BackgroundService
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
                        var evt = JsonSerializer.Deserialize<PaymentResultEvent>(Encoding.UTF8.GetString(ea.Body.ToArray()));
                        if (evt is not null)
                        {
                            using var scope = scopes.CreateScope();
                            var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
                            var order = await db.Orders.FirstOrDefaultAsync(x => x.Id == evt.OrderId, ct);
                            if (order is not null && order.Status == OrderStatus.NEW)
                            {
                                order.Status = evt.Outcome == PaymentOutcome.Succeeded ? OrderStatus.FINISHED : OrderStatus.CANCELLED;
                                order.UpdatedAtUtc = DateTime.UtcNow;
                                await db.SaveChangesAsync(ct);
                            }
                        }
                        ch.BasicAck(ea.DeliveryTag, false);
                    }
                    catch (Exception ex) { log.LogError(ex, "PaymentResult error"); ch.BasicNack(ea.DeliveryTag, false, true); }
                };

                ch.BasicConsume(Mq.PaymentResultQueue, autoAck: false, consumer);
                await Task.Delay(Timeout.Infinite, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
            catch (Exception ex) { log.LogError(ex, "Orders Consumer error"); await Task.Delay(2000, ct); }
        }
    }
}