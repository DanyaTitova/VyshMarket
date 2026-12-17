using Microsoft.EntityFrameworkCore;
using Npgsql;
using VyshMarket.PaymentsService;

var builder = WebApplication.CreateBuilder(args);
var connStr = builder.Configuration.GetConnectionString("PaymentsDb") ?? "Host=localhost;Port=5432;Database=payments_db;Username=vyshmarket;Password=password";

builder.Services.Configure<RabbitMqOptions>(builder.Configuration.GetSection("RabbitMq"));
builder.Services.AddDbContext<PaymentsDbContext>(o => o.UseNpgsql(connStr));
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddHostedService<OrderCreatedConsumer>();
builder.Services.AddHostedService<InboxProcessor>();
builder.Services.AddHostedService<OutboxPublisher>();

var app = builder.Build();

await EnsureDatabaseExistsAsync(connStr);
using (var scope = app.Services.CreateScope())
    await scope.ServiceProvider.GetRequiredService<PaymentsDbContext>().Database.EnsureCreatedAsync();

app.UseSwagger();
app.UseSwaggerUI();

app.MapPost("/api/payments/accounts", async (CreateAccountRequest req, PaymentsDbContext db, CancellationToken ct) =>
{
    if (req.UserId == Guid.Empty) return Results.BadRequest("Invalid UserId.");
    if (await db.Accounts.AnyAsync(x => x.UserId == req.UserId, ct)) return Results.Conflict("Account already exists.");
    var now = DateTime.UtcNow;
    var acc = new Account { UserId = req.UserId, Balance = 0m, CreatedAtUtc = now, UpdatedAtUtc = now };
    db.Accounts.Add(acc);
    await db.SaveChangesAsync(ct);
    return Results.Created($"/api/payments/accounts/{acc.UserId}", new AccountBalanceResponse(acc.UserId, acc.Balance, acc.UpdatedAtUtc));
});

app.MapPost("/api/payments/accounts/{userId:guid}/topup", async (Guid userId, TopUpAccountRequest req, PaymentsDbContext db, CancellationToken ct) =>
{
    if (req.Amount <= 0) return Results.BadRequest("Amount must be > 0.");
    var updated = await db.Accounts.Where(x => x.UserId == userId)
        .ExecuteUpdateAsync(s => s.SetProperty(x => x.Balance, x => x.Balance + req.Amount).SetProperty(x => x.UpdatedAtUtc, DateTime.UtcNow), ct);
    if (updated == 0) return Results.NotFound();
    var acc = await db.Accounts.AsNoTracking().FirstAsync(x => x.UserId == userId, ct);
    return Results.Ok(new AccountBalanceResponse(acc.UserId, acc.Balance, acc.UpdatedAtUtc));
});

app.MapGet("/api/payments/accounts/{userId:guid}", async (Guid userId, PaymentsDbContext db, CancellationToken ct) =>
    await db.Accounts.AsNoTracking().FirstOrDefaultAsync(x => x.UserId == userId, ct) is { } a
        ? Results.Ok(new AccountBalanceResponse(a.UserId, a.Balance, a.UpdatedAtUtc))
        : Results.NotFound());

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