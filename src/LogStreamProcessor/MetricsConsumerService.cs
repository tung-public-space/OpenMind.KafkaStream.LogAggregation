using Confluent.Kafka;
using Logging.Contract;
using Newtonsoft.Json;
using Shared.Kafka;

namespace LogStreamProcessor;

// Simulate monitoring dashboard
public class MetricsConsumerService(
    KafkaSettings kafkaSettings,
    ILogger<MetricsConsumerService> logger,
    MetricsStore metricsStore) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Metrics consumer starting...");

        await Task.Delay(15000, stoppingToken);

        var config = new ConsumerConfig
        {
            BootstrapServers = kafkaSettings.BootstrapServers,
            GroupId = "metrics-consumer-service",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true
        };

        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(LoggingTopics.LogsMetrics);

        logger.LogInformation("Subscribed to {Topic}", LoggingTopics.LogsMetrics);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(stoppingToken);
                if (result?.Message?.Value == null) continue;

                var metrics = JsonConvert.DeserializeObject<ServiceMetrics>(result.Message.Value);
                if (metrics == null) continue;

                metricsStore.AddMetrics(metrics);

                logger.LogInformation(
                    "📊 Service: {Service} | Window: {WindowStart:HH:mm} - {WindowEnd:HH:mm} | " +
                    "Requests: {TotalRequests} | Errors: {ErrorCount} ({ErrorRate:F1}%) | " +
                    "P95: {P95}ms | P99: {P99}ms",
                    metrics.Service,
                    metrics.WindowStart,
                    metrics.WindowEnd,
                    metrics.TotalRequests,
                    metrics.ErrorCount,
                    metrics.ErrorRate,
                    metrics.P95LatencyMs,
                    metrics.P99LatencyMs);

                CheckSloViolations(metrics);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error consuming metrics");
                await Task.Delay(1000, stoppingToken);
            }
        }

        logger.LogInformation("Metrics consumer stopped");
    }

    private void CheckSloViolations(ServiceMetrics metrics)
    {
        if (metrics.ErrorRate > 5)
        {
            logger.LogWarning(
                "🚨 SLO VIOLATION: {Service} error rate {ErrorRate:F1}% exceeds 5% threshold",
                metrics.Service, metrics.ErrorRate);
        }

        if (metrics.P99LatencyMs > 1000)
        {
            logger.LogWarning(
                "🚨 SLO VIOLATION: {Service} P99 latency {P99}ms exceeds 1000ms threshold",
                metrics.Service, metrics.P99LatencyMs);
        }

        if (metrics.ErrorCount > 10)
        {
            logger.LogWarning(
                "🚨 ALERT: {Service} detected spike in errors: {ErrorCount} errors in 1 minute",
                metrics.Service, metrics.ErrorCount);
        }
    }
}

public class MetricsStore
{
    private readonly Dictionary<string, List<ServiceMetrics>> _metricsByService = new();
    private readonly object _lock = new();
    private const int MaxMetricsPerService = 60; // Keep last 60 minutes

    public void AddMetrics(ServiceMetrics metrics)
    {
        lock (_lock)
        {
            if (!_metricsByService.ContainsKey(metrics.Service))
            {
                _metricsByService[metrics.Service] = new List<ServiceMetrics>();
            }

            _metricsByService[metrics.Service].Add(metrics);

            // Keep only recent metrics
            if (_metricsByService[metrics.Service].Count > MaxMetricsPerService)
            {
                _metricsByService[metrics.Service].RemoveAt(0);
            }
        }
    }

    public IEnumerable<ServiceMetrics> GetMetricsByService(string service)
    {
        lock (_lock)
        {
            if (_metricsByService.TryGetValue(service, out var metrics))
            {
                return metrics.ToList();
            }
            return Enumerable.Empty<ServiceMetrics>();
        }
    }

    public IEnumerable<ServiceMetrics> GetLatestMetrics()
    {
        lock (_lock)
        {
            return _metricsByService.Values
                .Select(list => list.LastOrDefault())
                .Where(m => m != null)
                .Cast<ServiceMetrics>()
                .ToList();
        }
    }

    public IEnumerable<string> GetServices()
    {
        lock (_lock)
        {
            return _metricsByService.Keys.ToList();
        }
    }
}
