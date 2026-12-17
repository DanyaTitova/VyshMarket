using Microsoft.EntityFrameworkCore;

namespace VyshMarket.OrdersService;

public enum OrderStatus { NEW = 0, FINISHED = 1, CANCELLED = 2 }

public sealed class Order
{
    public Guid Id { get; set; }
    public Guid UserId { get; set; }
    public decimal Amount { get; set; }
    public string Description { get; set; } = "";
    public OrderStatus Status { get; set; }
    public DateTime CreatedAtUtc { get; set; }
    public DateTime UpdatedAtUtc { get; set; }
}

public sealed class OutboxMessage
{
    public Guid Id { get; set; }
    public string EventType { get; set; } = "";
    public string Payload { get; set; } = "";
    public DateTime OccurredAtUtc { get; set; }
    public DateTime? PublishedAtUtc { get; set; }
}

public sealed record CreateOrderRequest(Guid UserId, decimal Amount, string Description);
public sealed record OrderResponse(Guid Id, Guid UserId, decimal Amount, string Description, OrderStatus Status, DateTime CreatedAtUtc, DateTime UpdatedAtUtc);
public sealed record OrderStatusResponse(Guid Id, OrderStatus Status, DateTime UpdatedAtUtc);

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.Entity<Order>(e => { e.ToTable("orders"); e.HasKey(x => x.Id); e.Property(x => x.Amount).HasPrecision(18, 2); e.HasIndex(x => x.UserId); });
        b.Entity<OutboxMessage>(e => { e.ToTable("outbox_messages"); e.HasKey(x => x.Id); e.HasIndex(x => x.PublishedAtUtc); });
    }
}