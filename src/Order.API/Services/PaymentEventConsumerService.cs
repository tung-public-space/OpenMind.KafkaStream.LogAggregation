using Confluent.Kafka;
using Order.Contract;
using Payment.Contract;
using Shared.Kafka;

namespace Order.API.Services;

public class PaymentEventConsumerService(
    IServiceProvider serviceProvider,
    KafkaSettings kafkaSettings,
    ILogger<PaymentEventConsumerService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Payment event consumer starting...");

        await Task.Delay(5000, stoppingToken);

        var consumerSettings = new KafkaSettings
        {
            BootstrapServers = kafkaSettings.BootstrapServers,
            GroupId = "order-service-payment-consumer",
            EnableAutoCommit = true,
            AutoOffsetReset = "earliest"
        };

        using var consumer = new KafkaConsumer<PaymentEventEnvelope>(consumerSettings);
        consumer.Subscribe(PaymentTopics.Payments);

        logger.LogInformation("Subscribed to {Topic} (filtering for PaymentProcessed events)", PaymentTopics.Payments);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(stoppingToken);
                if (result?.Message?.Value == null) continue;

                var envelope = result.Message.Value;
                
                if (envelope.EventType != "PaymentProcessed")
                {
                    logger.LogDebug("Skipping event type {EventType}", envelope.EventType);
                    continue;
                }
                
                if (envelope.Payment == null) continue;

                logger.LogInformation("Received PaymentProcessed event for order {OrderId}, Status: {Status}",
                    envelope.Payment.OrderId, envelope.Payment.Status);

                using var scope = serviceProvider.CreateScope();
                var orderService = scope.ServiceProvider.GetRequiredService<IOrderService>();

                var newStatus = envelope.Payment.Status switch
                {
                    PaymentStatus.Completed => OrderStatus.PaymentConfirmed,
                    PaymentStatus.Failed => OrderStatus.PaymentFailed,
                    PaymentStatus.Refunded => OrderStatus.Cancelled,
                    _ => OrderStatus.PaymentPending
                };

                await orderService.UpdateOrderStatusAsync(envelope.Payment.OrderId, newStatus);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error processing payment event");
                await Task.Delay(1000, stoppingToken);
            }
        }

        logger.LogInformation("Payment event consumer stopped");
    }
}
