using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

sealed class LedgerWorker(LedgerStore store, ConnectionFactory factory, ILogger<LedgerWorker> logger)
    : BackgroundService
{
    internal const string Queue = "ledger.committed.v1";

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await RunSessionAsync(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
            catch (Exception ex)
            {
                logger.LogWarning("Ledger delivery paused ({ErrorType}); retrying.", ex.GetType().Name);
                try { await Task.Delay(750, ct); }
                catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
            }
        }
    }

    private async Task RunSessionAsync(CancellationToken ct)
    {
        await using var connection = await factory.CreateConnectionAsync(ct);
        await using var publisher = await connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true), ct);
        await using var consumerChannel = await connection.CreateChannelAsync(cancellationToken: ct);
        await publisher.QueueDeclareAsync(Queue, durable: true, exclusive: false, autoDelete: false, cancellationToken: ct);
        await consumerChannel.BasicQosAsync(prefetchSize: 0, prefetchCount: 32, global: false, cancellationToken: ct);
        var consumer = new AsyncEventingBasicConsumer(consumerChannel);
        consumer.ReceivedAsync += async (_, args) =>
        {
            var paymentId = Encoding.UTF8.GetString(args.Body.Span);
            try
            {
                await store.ReceiveAsync(paymentId, args.CancellationToken);
                await consumerChannel.BasicAckAsync(args.DeliveryTag, multiple: false, cancellationToken: args.CancellationToken);
            }
            catch (Exception ex) when (!args.CancellationToken.IsCancellationRequested)
            {
                logger.LogWarning("Ledger receipt retry ({ErrorType}).", ex.GetType().Name);
                await Task.Delay(250, args.CancellationToken);
                await consumerChannel.BasicNackAsync(args.DeliveryTag, multiple: false, requeue: true,
                    cancellationToken: args.CancellationToken);
            }
        };
        await consumerChannel.BasicConsumeAsync(Queue, autoAck: false, consumer: consumer, cancellationToken: ct);
        while (connection.IsOpen && publisher.IsOpen && consumerChannel.IsOpen && !ct.IsCancellationRequested)
        {
            var ids = await store.PendingAsync(ct);
            if (ids.Count == 0)
            {
                await Task.Delay(40, ct);
                continue;
            }
            List<string> confirmed = [];
            foreach (var id in ids)
            {
                await publisher.BasicPublishAsync("", Queue, mandatory: true,
                    new BasicProperties { Persistent = true, MessageId = id },
                    Encoding.UTF8.GetBytes(id), ct);
                confirmed.Add(id);
            }
            await store.MarkPublishedAsync(confirmed, ct);
        }
    }
}
