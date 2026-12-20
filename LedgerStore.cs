using System.Data;
using Microsoft.Data.SqlClient;

sealed class LedgerStore(string password)
{
    private string ConnectionString(string catalog) => new SqlConnectionStringBuilder
    {
        DataSource = "tcp:127.0.0.1,15498",
        UserID = "sa",
        Password = password,
        InitialCatalog = catalog,
        TrustServerCertificate = true,
        ConnectTimeout = 5,
        ApplicationName = "LocalPaymentsLab"
    }.ConnectionString;

    public async Task InitializeAsync(CancellationToken ct)
    {
        await using (var conn = new SqlConnection(ConnectionString("master")))
        {
            await conn.OpenAsync(ct);
            await using var create = new SqlCommand("IF DB_ID(N'LedgerLab') IS NULL CREATE DATABASE [LedgerLab];", conn);
            await create.ExecuteNonQueryAsync(ct);
        }
        await using var db = await OpenAsync(ct);
        await using var schema = new SqlCommand("""
            IF OBJECT_ID('Payments', 'U') IS NULL
              CREATE TABLE Payments (
                Id varchar(80) NOT NULL PRIMARY KEY,
                Source varchar(80) NOT NULL,
                Destination varchar(80) NOT NULL,
                Amount bigint NOT NULL CHECK (Amount > 0),
                CHECK (Source <> Destination)
              );
            IF OBJECT_ID('Entries', 'U') IS NULL
              CREATE TABLE Entries (
                PaymentId varchar(80) NOT NULL REFERENCES Payments(Id),
                Side char(1) NOT NULL,
                Account varchar(80) NOT NULL,
                Amount bigint NOT NULL,
                PRIMARY KEY (PaymentId, Side),
                CHECK ((Side = 'D' AND Amount < 0) OR (Side = 'C' AND Amount > 0))
              );
            IF OBJECT_ID('Outbox', 'U') IS NULL
              CREATE TABLE Outbox (
                PaymentId varchar(80) NOT NULL PRIMARY KEY REFERENCES Payments(Id),
                Sequence bigint IDENTITY(1,1) NOT NULL,
                Published bit NOT NULL DEFAULT 0
              );
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID('Outbox') AND name='IX_Outbox_Pending')
              CREATE INDEX IX_Outbox_Pending ON Outbox(Sequence) INCLUDE (PaymentId) WHERE Published=0;
            IF OBJECT_ID('Receipts', 'U') IS NULL
              CREATE TABLE Receipts (PaymentId varchar(80) NOT NULL PRIMARY KEY REFERENCES Payments(Id));
            """, db);
        await schema.ExecuteNonQueryAsync(ct);
    }

    public async Task<SqlConnection> OpenAsync(CancellationToken ct)
    {
        var conn = new SqlConnection(ConnectionString("LedgerLab"));
        try { await conn.OpenAsync(ct); return conn; }
        catch { await conn.DisposeAsync(); throw; }
    }

    private static void Key(SqlCommand command, string name, string value) =>
        command.Parameters.Add(name, SqlDbType.VarChar, 80).Value = value;

    public async Task<int> RecordAsync(string id, Transfer transfer, CancellationToken ct)
    {
        await using var db = await OpenAsync(ct);
        await using var cmd = new SqlCommand("""
            SET XACT_ABORT ON;
            BEGIN TRANSACTION;
            DECLARE @code int;
            IF EXISTS (SELECT 1 FROM Payments WITH (UPDLOCK,HOLDLOCK) WHERE Id=@id)
              SELECT @code=CASE WHEN Source=@src AND Destination=@dst AND Amount=@amount THEN 200 ELSE 409 END
              FROM Payments WHERE Id=@id;
            ELSE
            BEGIN
              INSERT INTO Payments VALUES (@id,@src,@dst,@amount);
              INSERT INTO Entries VALUES (@id,'D',@src,-@amount),(@id,'C',@dst,@amount);
              INSERT INTO Outbox (PaymentId) VALUES (@id);
              SET @code=201;
            END;
            COMMIT;
            SELECT @code;
            """, db);
        Key(cmd, "@id", id);
        Key(cmd, "@src", transfer.From!);
        Key(cmd, "@dst", transfer.To!);
        cmd.Parameters.Add("@amount", SqlDbType.BigInt).Value = transfer.AmountMinor;
        return (int)(await cmd.ExecuteScalarAsync(ct))!;
    }

    public async Task<List<string>> PendingAsync(CancellationToken ct)
    {
        await using var db = await OpenAsync(ct);
        await using var cmd = new SqlCommand("SELECT TOP(100) PaymentId FROM Outbox WHERE Published=0 ORDER BY Sequence", db);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        List<string> result = [];
        while (await reader.ReadAsync(ct)) result.Add(reader.GetString(0));
        return result;
    }

    public async Task MarkPublishedAsync(List<string> confirmed, CancellationToken ct)
    {
        if (confirmed.Count == 0) return;
        await using var db = await OpenAsync(ct);
        using var batch = new SqlBatch(db);
        foreach (var id in confirmed)
        {
            var cmd = new SqlBatchCommand("UPDATE Outbox SET Published=1 WHERE PaymentId=@id AND Published=0");
            cmd.Parameters.Add(new SqlParameter("@id", SqlDbType.VarChar, 80) { Value = id });
            batch.BatchCommands.Add(cmd);
        }
        await batch.ExecuteNonQueryAsync(ct);
    }

    public async Task ReceiveAsync(string id, CancellationToken ct)
    {
        await using var db = await OpenAsync(ct);
        await using var cmd = new SqlCommand("""
            INSERT INTO Receipts (PaymentId)
            SELECT @id WHERE NOT EXISTS (SELECT 1 FROM Receipts WITH(UPDLOCK,HOLDLOCK) WHERE PaymentId=@id);
            """, db);
        Key(cmd, "@id", id);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<Verification> VerifyAsync(string prefix, CancellationToken ct)
    {
        await using var db = await OpenAsync(ct);
        await using var cmd = new SqlCommand("""
            SELECT
              (SELECT COUNT_BIG(*) FROM Payments WHERE Id LIKE @pattern),
              (SELECT COUNT_BIG(*) FROM Entries WHERE PaymentId LIKE @pattern),
              (SELECT COALESCE(SUM(Amount),0) FROM Entries WHERE PaymentId LIKE @pattern),
              (SELECT COUNT_BIG(*) FROM Payments p OUTER APPLY
                (SELECT COUNT_BIG(*) AS LineCount, COALESCE(SUM(e.Amount),0) AS Net
                 FROM Entries e WHERE e.PaymentId=p.Id) x
                WHERE p.Id LIKE @pattern AND (x.LineCount<>2 OR x.Net<>0)),
              (SELECT COUNT_BIG(*) FROM Outbox WHERE PaymentId LIKE @pattern AND Published=0),
              (SELECT COUNT_BIG(*) FROM Receipts WHERE PaymentId LIKE @pattern);
            """, db);
        cmd.Parameters.Add("@pattern", SqlDbType.VarChar, 81).Value = prefix + "%";
        await using var result = await cmd.ExecuteReaderAsync(ct);
        await result.ReadAsync(ct);
        return new(result.GetInt64(0), result.GetInt64(1), result.GetInt64(2), result.GetInt64(3), result.GetInt64(4), result.GetInt64(5));
    }
}
