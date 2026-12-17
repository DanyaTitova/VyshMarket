using Microsoft.EntityFrameworkCore;

namespace VyshMarket.PaymentsService;

public sealed class Account
{
    public Guid UserId { get; set; }
    public decimal Balance { get; set; }
    public DateTime CreatedAtUtc { get; set; }
    public DateTime UpdatedAtUtc { get; set; }
}

public sealed class InboxMessage
{
    public Guid MessageId { get; set; }
    public string EventType { get; set; } = "";
    public string Payload { get; set; } = "";
    public DateTime ReceivedAtUtc { get; set; }
    public DateTime? ProcessedAtUtc { get; set; }
}

public sealed class OutboxMessage
{
    public Guid Id { get; set; }
    public string EventType { get; set; } = "";
    public string Payload { get; set; } = "";
    public DateTime OccurredAtUtc { get; set; }
    public DateTime? PublishedAtUtc { get; set; }
}

public sealed record CreateAccountRequest(Guid UserId);
public sealed record TopUpAccountRequest(decimal Amount);
public sealed record AccountBalanceResponse(Guid UserId, decimal Balance, DateTime UpdatedAtUtc);

public sealed class PaymentsDbContext(DbContextOptions<PaymentsDbContext> options) : DbContext(options)
{
    public DbSet<Account> Accounts => Set<Account>();
    public DbSet<InboxMessage> InboxMessages => Set<InboxMessage>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.Entity<Account>(e => { e.ToTable("accounts"); e.HasKey(x => x.UserId); e.Property(x => x.Balance).HasPrecision(18, 2); });
        b.Entity<InboxMessage>(e => { e.ToTable("inbox_messages"); e.HasKey(x => x.MessageId); e.HasIndex(x => x.ProcessedAtUtc); });
        b.Entity<OutboxMessage>(e => { e.ToTable("outbox_messages"); e.HasKey(x => x.Id); e.HasIndex(x => x.PublishedAtUtc); });
    }
}