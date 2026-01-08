using Shared.Kafka;
using LogStreamProcessor;

var builder = Host.CreateApplicationBuilder(args);

var kafkaSettings = new KafkaSettings
{
    BootstrapServers = builder.Configuration.GetValue<string>("Kafka:BootstrapServers") ?? "localhost:9092",
    ApplicationId = "log-aggregation-processor"
};
builder.Services.AddSingleton(kafkaSettings);

builder.Services.AddSingleton<MetricsStore>();
builder.Services.AddHostedService<Worker>();
builder.Services.AddHostedService<MetricsConsumerService>();

var host = builder.Build();
host.Run();
