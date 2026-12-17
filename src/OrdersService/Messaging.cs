using System.Text;
using RabbitMQ.Client;

namespace VyshMarket.OrdersService;

public sealed class RabbitMqOptions
{
    public string HostName { get; set; } = "localhost";
    public int Port { get; set; } = 5672;
    public string UserName { get; set; } = "guest";
    public string Password { get; set; } = "guest";
}

public enum PaymentOutcome { Succeeded = 1, Failed = 2 }

public sealed record OrderCreatedEvent(Guid EventId, Guid OrderId, Guid UserId, decimal Amount, string Description, DateTime CreatedAtUtc);
public sealed record PaymentResultEvent(Guid EventId, Guid OrderId, Guid UserId, decimal Amount, PaymentOutcome Outcome, string Reason, DateTime ProcessedAtUtc);

public static class Mq
{
    public const string OrdersExchange = "vyshmarket.orders.exchange";
    public const string PaymentsExchange = "vyshmarket.payments.exchange";
    public const string OrderCreatedKey = "order.created";
    public const string PaymentResultKey = "payment.result";
    public const string PaymentResultQueue = "orders.payment-result.queue";

    public static IConnection Connect(RabbitMqOptions o) => new ConnectionFactory
    {
        HostName = o.HostName, Port = o.Port, UserName = o.UserName, Password = o.Password,
        DispatchConsumersAsync = true, AutomaticRecoveryEnabled = true
    }.CreateConnection();

    public static void Setup(IModel ch)
    {
        ch.ExchangeDeclare(OrdersExchange, ExchangeType.Topic, durable: true);
        ch.ExchangeDeclare(PaymentsExchange, ExchangeType.Topic, durable: true);
        ch.QueueDeclare(PaymentResultQueue, durable: true, exclusive: false, autoDelete: false);
        ch.QueueBind(PaymentResultQueue, PaymentsExchange, PaymentResultKey);
    }

    public static void Publish(IModel ch, string exchange, string key, string msgId, string json)
    {
        var props = ch.CreateBasicProperties();
        props.Persistent = true;
        props.MessageId = msgId;
        ch.BasicPublish(exchange, key, basicProperties: props, body: Encoding.UTF8.GetBytes(json));
    }
}