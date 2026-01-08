using Shared.Kafka;
using Streamiz.Kafka.Net;

namespace LogStreamProcessor;

public class Worker(ILogger<Worker> logger, KafkaSettings kafkaSettings) : BackgroundService
{
    private KafkaStream? _stream;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Kafka Streams processor starting...");

        await Task.Delay(10000, stoppingToken);

        try
        {
            var config = LogAggregationTopology.CreateConfig(kafkaSettings.BootstrapServers);

            var builder = new StreamBuilder();
            var topology = LogAggregationTopology.BuildTopology(builder);

            logger.LogInformation("Kafka Streams topology:\n{Topology}", topology.Describe());

            logger.LogInformation(@"
                ╔══════════════════════════════════════════════════════════════════╗
                ║           STREAMIZ KAFKA STREAMS PROCESSOR                       ║
                ╠══════════════════════════════════════════════════════════════════╣
                ║  Processing Pipeline (using Streamiz.Kafka.Net):                 ║
                ║                                                                  ║
                ║  logs.raw                                                        ║
                ║      │                                                           ║
                ║      ▼                                                           ║
                ║  SelectKey(service)  ──  Re-key by service name                  ║
                ║      │                                                           ║
                ║      ▼                                                           ║
                ║  GroupByKey          ──  Group events by service                 ║
                ║      │                                                           ║
                ║      ▼                                                           ║
                ║  WindowedBy(1 min)   ──  Tumbling window aggregation             ║
                ║      │                                                           ║
                ║      ▼                                                           ║
                ║  Aggregate           ──  Count, sum latencies, track errors      ║
                ║      │                                                           ║
                ║      ▼                                                           ║
                ║  Map(ServiceMetrics) ──  Compute P50/P95/P99, error rate         ║
                ║      │                                                           ║
                ║      ▼                                                           ║
                ║  logs.metrics        ──  Output aggregated metrics               ║
                ║                                                                  ║
                ╚══════════════════════════════════════════════════════════════════╝
                ");

            _stream = new KafkaStream(topology, config);
            
            await _stream.StartAsync(stoppingToken);

            logger.LogInformation("Kafka Streams processor started successfully");

            while (!stoppingToken.IsCancellationRequested)
            {
                await Task.Delay(5000, stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            logger.LogInformation("Kafka Streams processor stopping...");
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Error in Kafka Streams processor");
            throw;
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        logger.LogInformation("Kafka Streams processor shutting down...");
        _stream?.Dispose();
        await base.StopAsync(cancellationToken);
    }
}
