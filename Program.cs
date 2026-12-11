using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Channels;

namespace ResilientWebhookPipeline;

public sealed record WebhookProcessingResult(
    CriticalWebhookData CriticalData,
    bool HasSchemaDrift,
    string? DriftedMetadataRawJson,
    string? DriftReason
);

public sealed record CriticalWebhookData(
    string CustomerId,
    string SubscriptionStatus,
    decimal TotalAmount
);

public sealed class StrictMetadata
{
    public int? ZipCode { get; init; }
    public string? Notes { get; init; }
}

public sealed class WebhookProcessor
{
    private static readonly JsonSerializerOptions StrictMetadataOptions = new()
    {
        PropertyNameCaseInsensitive = true,
        UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow
    };

    private readonly Action<string> _logWarning;
    private readonly Action<string> _logInfo;
    private readonly ConcurrentDictionary<string, CustomerChannelEntry> _customerChannels = new(StringComparer.Ordinal);

    public WebhookProcessor(Action<string>? logWarning = null, Action<string>? logInfo = null)
    {
        _logWarning = logWarning ?? Console.WriteLine;
        _logInfo = logInfo ?? Console.WriteLine;
    }

    public WebhookProcessingResult ProcessPayload(string jsonInput)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(jsonInput);

        using JsonDocument doc = JsonDocument.Parse(jsonInput);
        JsonElement root = doc.RootElement;

        if (root.ValueKind != JsonValueKind.Object)
        {
            throw new InvalidOperationException("Webhook payload root must be a JSON object.");
        }

        string customerId = ExtractRequiredString(root, "CustomerId");
        string subscriptionStatus = ExtractRequiredString(root, "SubscriptionStatus");
        decimal totalAmount = ExtractRequiredDecimal(root, "TotalAmount");

        var criticalData = new CriticalWebhookData(customerId, subscriptionStatus, totalAmount);

        bool hasDrift = false;
        string? driftedRawJson = null;
        string? driftReason = null;

        if (root.TryGetProperty("metadata", out JsonElement metadataElement) &&
            metadataElement.ValueKind != JsonValueKind.Null)
        {
            string rawMetadata = metadataElement.GetRawText();

            try
            {
                _ = JsonSerializer.Deserialize<StrictMetadata>(rawMetadata, StrictMetadataOptions);
            }
            catch (JsonException ex)
            {
                hasDrift = true;
                driftedRawJson = rawMetadata;
                driftReason = ex.Message;

                EmitWarning(
                    $"[Schema Drift Warning] CustomerId={customerId} | Reason={ex.Message} | RawMetadata={rawMetadata}"
                );
            }
        }

        return new WebhookProcessingResult(
            CriticalData: criticalData,
            HasSchemaDrift: hasDrift,
            DriftedMetadataRawJson: driftedRawJson,
            DriftReason: driftReason
        );
    }

    public async Task<IReadOnlyList<WebhookProcessingResult>> ProcessBatchOrderedPerEntityAsync(
        IEnumerable<string> payloads,
        Func<WebhookProcessingResult, Task> downstreamHandler,
        int maxConcurrentCustomers = 8,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(payloads);
        ArgumentNullException.ThrowIfNull(downstreamHandler);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxConcurrentCustomers, 1);

        var results = new ConcurrentBag<WebhookProcessingResult>();
        var consumerTasks = new ConcurrentBag<Task>();
        using var customerConcurrencyGate = new SemaphoreSlim(maxConcurrentCustomers, maxConcurrentCustomers);


        foreach (string rawJson in payloads)
        {
            cancellationToken.ThrowIfCancellationRequested();

            string entityKey = ExtractEntityKeyForOrdering(rawJson);
            CustomerChannelEntry entry = GetOrCreateEntry(
                entityKey,
                downstreamHandler,
                results,
                customerConcurrencyGate,
                consumerTasks,
                cancellationToken
            );

            await entry.Channel.Writer.WriteAsync(rawJson, cancellationToken).ConfigureAwait(false);
        }

        foreach (CustomerChannelEntry entry in _customerChannels.Values)
        {
            entry.Channel.Writer.TryComplete();
        }

        await Task.WhenAll(consumerTasks).ConfigureAwait(false);
        _logInfo($"Processed {results.Count} webhook payload(s). Active cached customer channels: {_customerChannels.Count}.");

        return results.ToArray();
    }

    private CustomerChannelEntry GetOrCreateEntry(
        string entityKey,
        Func<WebhookProcessingResult, Task> downstreamHandler,
        ConcurrentBag<WebhookProcessingResult> results,
        SemaphoreSlim customerConcurrencyGate,
        ConcurrentBag<Task> consumerTasks,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            if (_customerChannels.TryGetValue(entityKey, out CustomerChannelEntry? existing))
            {
                if (existing.TryReserveEnqueue())
                {
                    return existing;
                }

                Thread.SpinWait(1);
                continue;
            }

            var created = new CustomerChannelEntry(entityKey);
            created.TryReserveEnqueue();

            if (_customerChannels.TryAdd(entityKey, created))
            {
                Task worker = ConsumeCustomerChannelAsync(
                    created,
                    downstreamHandler,
                    results,
                    customerConcurrencyGate,
                    cancellationToken
                );
                consumerTasks.Add(worker);
                return created;
            }
        }
    }

    private async Task ConsumeCustomerChannelAsync(
        CustomerChannelEntry entry,
        Func<WebhookProcessingResult, Task> downstreamHandler,
        ConcurrentBag<WebhookProcessingResult> results,
        SemaphoreSlim customerConcurrencyGate,
        CancellationToken cancellationToken)
    {
        await customerConcurrencyGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await foreach (string rawJson in entry.Channel.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                try
                {
                    WebhookProcessingResult result = ProcessPayload(rawJson);
                    await downstreamHandler(result).ConfigureAwait(false);
                    results.Add(result);
                }
                finally
                {
                    entry.ReleaseItem();
                }
            }
        }
        finally
        {
            if (entry.TryMarkRetiringIfIdle())
            {
                _customerChannels.TryRemove(KeyValuePair.Create(entry.EntityKey, entry));
            }

            customerConcurrencyGate.Release();
        }
    }

    private static string ExtractEntityKeyForOrdering(string rawJson)
    {
        try
        {
            using var doc = JsonDocument.Parse(rawJson);
            if (doc.RootElement.ValueKind == JsonValueKind.Object &&
                doc.RootElement.TryGetProperty("CustomerId", out var prop) &&
                prop.ValueKind == JsonValueKind.String &&
                !string.IsNullOrWhiteSpace(prop.GetString()))
            {
                return prop.GetString()!;
            }
        }
        catch (JsonException)
        {
            // Let ProcessPayload surface structural JSON errors.
        }

        return "__UNKNOWN_CUSTOMER__";
    }

    private static string ExtractRequiredString(JsonElement root, string propertyName)
    {
        if (!root.TryGetProperty(propertyName, out JsonElement prop) ||
            prop.ValueKind != JsonValueKind.String)
        {
            throw new InvalidOperationException($"Missing or invalid required string field '{propertyName}'.");
        }

        string? value = prop.GetString();
        if (string.IsNullOrWhiteSpace(value))
        {
            throw new InvalidOperationException($"Required field '{propertyName}' cannot be empty.");
        }

        return value;
    }

    private static decimal ExtractRequiredDecimal(JsonElement root, string propertyName)
    {
        if (!root.TryGetProperty(propertyName, out JsonElement prop) ||
            prop.ValueKind != JsonValueKind.Number ||
            !prop.TryGetDecimal(out decimal value))
        {
            throw new InvalidOperationException($"Missing or invalid required decimal field '{propertyName}'.");
        }

        return value;
    }

    private void EmitWarning(string message) => _logWarning(message);

    private sealed class CustomerChannelEntry
    {
        private readonly object _sync = new();
        private int _pendingItems;
        private bool _retiring;

        public CustomerChannelEntry(string entityKey)
        {
            EntityKey = entityKey;
            Channel = System.Threading.Channels.Channel.CreateUnbounded<string>(
                new UnboundedChannelOptions { SingleReader = true }
            );
        }

        public string EntityKey { get; }
        public Channel<string> Channel { get; }

        public bool TryReserveEnqueue()
        {
            lock (_sync)
            {
                if (_retiring)
                {
                    return false;
                }

                _pendingItems++;
                return true;
            }
        }

        public void ReleaseItem()
        {
            lock (_sync)
            {
                _pendingItems--;
            }
        }

        public bool TryMarkRetiringIfIdle()
        {
            lock (_sync)
            {
                if (_pendingItems > 0)
                {
                    return false;
                }

                _retiring = true;
                Channel.Writer.TryComplete();
                return true;
            }
        }
    }
}

public static class Program
{
    public static async Task Main()
    {
        string[] orderedCustomerAEvents =
        [
            """{"CustomerId":"CUST-A","SubscriptionStatus":"Active","TotalAmount":100.00,"metadata":{"zipCode":12345,"notes":"Create"}}""",
            """{"CustomerId":"CUST-A","SubscriptionStatus":"Active","TotalAmount":150.50,"metadata":{"zipCode":"12345-678","notes":["Update","VIP"]}}""",
            """{"CustomerId":"CUST-A","SubscriptionStatus":"Canceled","TotalAmount":0.00,"metadata":{"zipCode":12345,"notes":"Cancel"}}"""
        ];

        string[] customerBEvents =
        [
            """{"CustomerId":"CUST-B","SubscriptionStatus":"Active","TotalAmount":49.00,"metadata":{"zipCode":90210,"notes":"Create"}}"""
        ];

        var processor = new WebhookProcessor(
            logWarning: warning => Console.WriteLine($"[WARN] {warning}"),
            logInfo: info => Console.WriteLine($"[INFO] {info}")
        );

        var executionTrace = new ConcurrentQueue<string>();

        await processor.ProcessBatchOrderedPerEntityAsync(
            payloads: orderedCustomerAEvents.Concat(customerBEvents),
            downstreamHandler: async item =>
            {
                await Task.Delay(15);
                executionTrace.Enqueue(
                    $"{item.CriticalData.CustomerId} | Status={item.CriticalData.SubscriptionStatus} | Amount={item.CriticalData.TotalAmount} | Drift={item.HasSchemaDrift}"
                );
            },
            maxConcurrentCustomers: 4
        );

        Console.WriteLine("\n--- Execution Order Trace ---");
        while (executionTrace.TryDequeue(out string? step))
        {
            Console.WriteLine(step);
        }
    }
}