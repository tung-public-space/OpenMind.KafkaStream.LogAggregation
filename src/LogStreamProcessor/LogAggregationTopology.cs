using System.Text;
using Confluent.Kafka;
using Logging.Contract;
using Newtonsoft.Json;
using Streamiz.Kafka.Net;
using Streamiz.Kafka.Net.SerDes;
using Streamiz.Kafka.Net.Stream;
using Streamiz.Kafka.Net.Table;

namespace LogStreamProcessor;

public static class LogAggregationTopology
{
    public static IStreamConfig CreateConfig(string bootstrapServers)
    {
        return new StreamConfig<StringSerDes, StringSerDes>
        {
            ApplicationId = "log-aggregation-processor",
            BootstrapServers = bootstrapServers,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            CommitIntervalMs = 1000,
            Guarantee = ProcessingGuarantee.AT_LEAST_ONCE,
            StateDir = Path.Combine(Path.GetTempPath(), "kafka-streams-state")
        };
    }

    public static Topology BuildTopology(StreamBuilder builder)
    {
        var logsStream = builder.Stream<string, LogEvent, StringSerDes, JsonSerDes<LogEvent>>(LoggingTopics.LogsRaw);

        var groupedStream = logsStream
            .GroupBy<string, StringSerDes, JsonSerDes<LogEvent>>((key, value, ctx) => value.Service);

        var windowedStream = groupedStream
            .WindowedBy(TumblingWindowOptions.Of(TimeSpan.FromMinutes(1)));

        var aggregatedTable = windowedStream
            .Aggregate(
                () => new MetricsAggregateState(),
                (key, logEvent, aggregate) => aggregate.Aggregate(logEvent),
                InMemoryWindows.As<string, MetricsAggregateState>("metrics-store")
                    .WithValueSerdes(new JsonSerDes<MetricsAggregateState>()));

        aggregatedTable
            .ToStream()
            .Filter((windowedKey, aggregate, ctx) => aggregate != null)
            .FlatMap<string, ServiceMetrics>((windowedKey, aggregate, ctx) =>
            {
                var metrics = aggregate.ToMetrics(
                    windowedKey.Window.StartMs,
                    windowedKey.Window.EndMs);
                
                return [KeyValuePair.Create(windowedKey.Key, metrics)];
            })
            .To<StringSerDes, JsonSerDes<ServiceMetrics>>(LoggingTopics.LogsMetrics);

        return builder.Build();
    }
}

public class JsonSerDes<T> : AbstractSerDes<T> where T : class
{
    private readonly JsonSerializerSettings _settings = new()
    {
        DateFormatHandling = DateFormatHandling.IsoDateFormat,
        NullValueHandling = NullValueHandling.Ignore
    };

    public override byte[] Serialize(T data, SerializationContext context)
    {
        if (data == null) return Array.Empty<byte>();
        var json = JsonConvert.SerializeObject(data, _settings);
        return Encoding.UTF8.GetBytes(json);
    }

    public override T Deserialize(byte[] data, SerializationContext context)
    {
        if (data == null || data.Length == 0) return default!;
        var json = Encoding.UTF8.GetString(data);
        return JsonConvert.DeserializeObject<T>(json, _settings)!;
    }
}

public class MetricsAggregateState
{
    public string Service { get; set; } = string.Empty;
    public long TotalRequests { get; set; }
    public long ErrorCount { get; set; }
    public long WarnCount { get; set; }
    public long TotalLatency { get; set; }
    public List<long> Latencies { get; set; } = new();

    public static MetricsAggregateState Create() => new();

    public MetricsAggregateState Aggregate(LogEvent logEvent)
    {
        Service = logEvent.Service;
        TotalRequests++;
        TotalLatency += logEvent.LatencyMs;
        Latencies.Add(logEvent.LatencyMs);

        if (logEvent.Level == "ERROR")
            ErrorCount++;
        else if (logEvent.Level == "WARN")
            WarnCount++;

        return this;
    }

    public ServiceMetrics ToMetrics(long windowStartMs, long windowEndMs)
    {
        var sortedLatencies = Latencies.OrderBy(l => l).ToList();
        var windowStart = DateTimeOffset.FromUnixTimeMilliseconds(windowStartMs).UtcDateTime;
        var windowEnd = DateTimeOffset.FromUnixTimeMilliseconds(windowEndMs).UtcDateTime;

        return new ServiceMetrics
        {
            Service = Service,
            WindowStart = windowStart,
            WindowEnd = windowEnd,
            TotalRequests = TotalRequests,
            ErrorCount = ErrorCount,
            WarnCount = WarnCount,
            ErrorRate = TotalRequests > 0 ? (double)ErrorCount / TotalRequests * 100 : 0,
            AvgLatencyMs = TotalRequests > 0 ? (double)TotalLatency / TotalRequests : 0,
            P50LatencyMs = GetPercentile(sortedLatencies, 50),
            P95LatencyMs = GetPercentile(sortedLatencies, 95),
            P99LatencyMs = GetPercentile(sortedLatencies, 99),
            MinLatencyMs = sortedLatencies.FirstOrDefault(),
            MaxLatencyMs = sortedLatencies.LastOrDefault()
        };
    }

    private static long GetPercentile(List<long> sortedValues, int percentile)
    {
        if (sortedValues.Count == 0) return 0;
        var index = (int)Math.Ceiling(percentile / 100.0 * sortedValues.Count) - 1;
        return sortedValues[Math.Max(0, Math.Min(index, sortedValues.Count - 1))];
    }
}