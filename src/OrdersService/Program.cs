using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using VyshMarket.OrdersService;

var builder = WebApplication.CreateBuilder(args);
var connStr = builder.Configuration.GetConnectionString("OrdersDb") ?? "Host=localhost;Port=5432;Database=orders_db;Username=vyshmarket;Password=password";

builder.Services.Configure<RabbitMqOptions>(builder.Configuration.GetSection("RabbitMq"));
builder.Services.AddDbContext<OrdersDbContext>(o => o.UseNpgsql(connStr));
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddHostedService<OutboxPublisher>();
builder.Services.AddHostedService<PaymentResultConsumer>();

var app = builder.Build();

await EnsureDatabaseExistsAsync(connStr);
using (var scope = app.Services.CreateScope())
    await scope.ServiceProvider.GetRequiredService<OrdersDbContext>().Database.EnsureCreatedAsync();

app.UseSwagger();
app.UseSwaggerUI();

static OrderResponse ToDto(Order o) => new(o.Id, o.UserId, o.Amount, o.Description, o.Status, o.CreatedAtUtc, o.UpdatedAtUtc);

app.MapPost("/api/orders", async (CreateOrderRequest req, OrdersDbContext db, CancellationToken ct) =>
{
    if (req.UserId == Guid.Empty || req.Amount <= 0) return Results.BadRequest("Invalid UserId or Amount.");
    var now = DateTime.UtcNow;
    var order = new Order { Id = Guid.NewGuid(), UserId = req.UserId, Amount = req.Amount, Description = req.Description.Trim(), Status = OrderStatus.NEW, CreatedAtUtc = now, UpdatedAtUtc = now };
    var eventId = Guid.NewGuid();
    var outbox = new OutboxMessage
    {
        Id = eventId,
        EventType = nameof(OrderCreatedEvent),
        Payload = JsonSerializer.Serialize(new OrderCreatedEvent(eventId, order.Id, order.UserId, order.Amount, order.Description, now)),
        OccurredAtUtc = now
    };
    await using var tx = await db.Database.BeginTransactionAsync(ct);
    db.Orders.Add(order);
    db.OutboxMessages.Add(outbox);
    await db.SaveChangesAsync(ct);
    await tx.CommitAsync(ct);
    return Results.Created($"/api/orders/{order.Id}", ToDto(order));
});

app.MapGet("/api/orders", async (Guid? userId, OrdersDbContext db, CancellationToken ct) =>
{
    var q = db.Orders.AsNoTracking();
    if (userId is { } uid && uid != Guid.Empty) q = q.Where(x => x.UserId == uid);
    var orders = await q.OrderByDescending(x => x.CreatedAtUtc).ToListAsync(ct);
    return Results.Ok(orders.Select(ToDto));
});

app.MapGet("/api/orders/{id:guid}", async (Guid id, OrdersDbContext db, CancellationToken ct) =>
    await db.Orders.AsNoTracking().FirstOrDefaultAsync(x => x.Id == id, ct) is { } o ? Results.Ok(ToDto(o)) : Results.NotFound());

app.MapGet("/api/orders/{id:guid}/status", async (Guid id, OrdersDbContext db, CancellationToken ct) =>
    await db.Orders.AsNoTracking().Where(x => x.Id == id).Select(x => new OrderStatusResponse(x.Id, x.Status, x.UpdatedAtUtc)).FirstOrDefaultAsync(ct) is { } s ? Results.Ok(s) : Results.NotFound());

app.Run();

static async Task EnsureDatabaseExistsAsync(string cs)
{
    var b = new NpgsqlConnectionStringBuilder(cs);
    var dbName = b.Database!;
    b.Database = "postgres";
    await using var conn = new NpgsqlConnection(b.ConnectionString);
    await conn.OpenAsync();
    await using var cmd = conn.CreateCommand();
    cmd.CommandText = $"SELECT 1 FROM pg_database WHERE datname = '{dbName}'";
    if (await cmd.ExecuteScalarAsync() is null)
    {
        cmd.CommandText = $"CREATE DATABASE \"{dbName}\"";
        await cmd.ExecuteNonQueryAsync();
    }
}