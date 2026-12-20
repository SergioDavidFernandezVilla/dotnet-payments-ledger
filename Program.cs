using System.Text;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;
using RabbitMQ.Client;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls("http://127.0.0.1:18771");
builder.Logging.SetMinimumLevel(LogLevel.Warning);
string sqlPassword = builder.Configuration["LEDGER_SQL_PASSWORD"] ??
    throw new InvalidOperationException("Set LEDGER_SQL_PASSWORD.");
string rabbitPassword = builder.Configuration["LEDGER_RABBIT_PASSWORD"] ??
    throw new InvalidOperationException("Set LEDGER_RABBIT_PASSWORD.");
var factory = new ConnectionFactory
{
    HostName = "127.0.0.1",
    Port = 15698,
    UserName = "ledger",
    Password = rabbitPassword,
    AutomaticRecoveryEnabled = false,
    RequestedConnectionTimeout = TimeSpan.FromSeconds(3)
};
if (args is ["--replay", var paymentId])
{
    if (!Key(paymentId) || !paymentId.StartsWith("lab-", StringComparison.Ordinal))
        throw new ArgumentException("Replay requires one synthetic benchmark ID.");
    await using var conn = await factory.CreateConnectionAsync();
    await using var channel = await conn.CreateChannelAsync(
        new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));
    for (var i = 0; i < 100; i++)
        await channel.BasicPublishAsync("", LedgerWorker.Queue, true,
            new BasicProperties { Persistent = true, MessageId = paymentId }, Encoding.UTF8.GetBytes(paymentId));
    return;
}
var database = new LedgerStore(sqlPassword);
await database.InitializeAsync(CancellationToken.None);
builder.Services.AddSingleton(database);
builder.Services.AddSingleton(factory);
builder.Services.AddHostedService<LedgerWorker>();
var app = builder.Build();

static bool Key(string? s) => s is not null && Regex.IsMatch(s, @"\A[a-z0-9-]{1,80}\z", RegexOptions.CultureInvariant);

app.MapGet("/health", async (LedgerStore store, CancellationToken ct) =>
{
    await using var connection = await store.OpenAsync(ct);
    return Results.Ok(new { sql = "ready" });
});
app.MapPut("/payments/{id}", async (string id, Transfer transfer, LedgerStore store, CancellationToken ct) =>
{
    if (!Key(id) || !Key(transfer.From) || !Key(transfer.To) ||
        transfer.From == transfer.To || transfer.AmountMinor is < 1 or > 1_000_000_000_000L)
        return Results.BadRequest(new { error = "invalid_transfer" });
    return await store.RecordAsync(id, transfer, ct) switch
    {
        201 => Results.Json(new { id }, statusCode: 201),
        200 => Results.Ok(new { id, replay = true }),
        _ => Results.Conflict(new { error = "idempotency_conflict" })
    };
});
app.MapGet("/verification", async (string prefix, LedgerStore store, CancellationToken ct) =>
    Key(prefix) ? Results.Ok(await store.VerifyAsync(prefix, ct)) : Results.BadRequest());
await app.RunAsync();

sealed record Transfer(string? From, string? To, long AmountMinor);
sealed record Verification(long Payments, long Entries, long Net, long Unbalanced, long Pending, long Receipts);
