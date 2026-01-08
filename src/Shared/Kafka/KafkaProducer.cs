using Confluent.Kafka;
using Logging.Contract;
using Newtonsoft.Json;

namespace Shared.Kafka;

public interface IKafkaProducer<TValue> : IDisposable
{
    Task<DeliveryResult<string, string>> ProduceAsync(string topic, string key, TValue value);
    Task<DeliveryResult<string, string>> ProduceAsync(string topic, TValue value);
}

public class KafkaProducer<TValue> : IKafkaProducer<TValue>
{
    private readonly IProducer<string, string> _producer;
    private readonly JsonSerializerSettings _jsonSettings;

    public KafkaProducer(KafkaSettings settings)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = settings.BootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            MaxInFlight = 5,
            MessageSendMaxRetries = 3,
            RetryBackoffMs = 100
        };

        _producer = new ProducerBuilder<string, string>(config).Build();
        _jsonSettings = new JsonSerializerSettings
        {
            DateFormatHandling = DateFormatHandling.IsoDateFormat,
            NullValueHandling = NullValueHandling.Ignore
        };
    }

    public async Task<DeliveryResult<string, string>> ProduceAsync(string topic, string key, TValue value)
    {
        var json = JsonConvert.SerializeObject(value, _jsonSettings);
        var message = new Message<string, string>
        {
            Key = key,
            Value = json,
            Timestamp = new Timestamp(DateTime.UtcNow)
        };

        return await _producer.ProduceAsync(topic, message);
    }

    public async Task<DeliveryResult<string, string>> ProduceAsync(string topic, TValue value)
    {
        var key = Guid.NewGuid().ToString();
        return await ProduceAsync(topic, key, value);
    }

    public void Dispose()
    {
        _producer?.Flush(TimeSpan.FromSeconds(10));
        _producer?.Dispose();
    }
}

public interface ILogEventProducer : IDisposable
{
    Task PublishLogAsync(LogEvent logEvent);
    Task PublishInfoAsync(string service, string message, long latencyMs, Dictionary<string, string>? metadata = null);
    Task PublishWarnAsync(string service, string message, long latencyMs, Dictionary<string, string>? metadata = null);
    Task PublishErrorAsync(string service, string message, long latencyMs, Dictionary<string, string>? metadata = null);
}

public class LogEventProducer : ILogEventProducer
{
    public const string DefaultLogsTopic = "logs.raw";
    
    private readonly IKafkaProducer<LogEvent> _producer;
    private readonly string _serviceName;
    private readonly string _logsTopic;

    public LogEventProducer(KafkaSettings settings, string serviceName, string? logsTopic = null)
    {
        _producer = new KafkaProducer<LogEvent>(settings);
        _serviceName = serviceName;
        _logsTopic = logsTopic ?? DefaultLogsTopic;
    }

    public async Task PublishLogAsync(LogEvent logEvent)
    {
        logEvent.Service = _serviceName;
        await _producer.ProduceAsync(_logsTopic, logEvent.Service, logEvent);
    }

    public async Task PublishInfoAsync(string service, string message, long latencyMs, Dictionary<string, string>? metadata = null)
    {
        var logEvent = CreateLogEvent("INFO", message, latencyMs, metadata);
        await PublishLogAsync(logEvent);
    }

    public async Task PublishWarnAsync(string service, string message, long latencyMs, Dictionary<string, string>? metadata = null)
    {
        var logEvent = CreateLogEvent("WARN", message, latencyMs, metadata);
        await PublishLogAsync(logEvent);
    }

    public async Task PublishErrorAsync(string service, string message, long latencyMs, Dictionary<string, string>? metadata = null)
    {
        var logEvent = CreateLogEvent("ERROR", message, latencyMs, metadata);
        await PublishLogAsync(logEvent);
    }

    private LogEvent CreateLogEvent(string level, string message, long latencyMs, Dictionary<string, string>? metadata)
    {
        return new LogEvent
        {
            Service = _serviceName,
            Level = level,
            Message = message,
            LatencyMs = latencyMs,
            Timestamp = DateTime.UtcNow,
            TraceId = Guid.NewGuid().ToString("N")[..16],
            SpanId = Guid.NewGuid().ToString("N")[..8],
            Metadata = metadata ?? new Dictionary<string, string>()
        };
    }

    public void Dispose()
    {
        _producer?.Dispose();
    }
}
