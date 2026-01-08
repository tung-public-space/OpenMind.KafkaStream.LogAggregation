using Payment.API.Models;
using Payment.Contract;
using Shared.Kafka;

namespace Payment.API.Services;

public class PaymentRequestConsumerService(
    IServiceProvider serviceProvider,
    KafkaSettings kafkaSettings,
    ILogger<PaymentRequestConsumerService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Payment request consumer starting...");

        await Task.Delay(5000, stoppingToken);

        var consumerSettings = new KafkaSettings
        {
            BootstrapServers = kafkaSettings.BootstrapServers,
            GroupId = "payment-service-request-consumer",
            EnableAutoCommit = true,
            AutoOffsetReset = "earliest"
        };

        using var consumer = new KafkaConsumer<PaymentEventEnvelope>(consumerSettings);
        consumer.Subscribe(PaymentTopics.Payments);

        logger.LogInformation("Subscribed to {Topic} (filtering for PaymentRequested events)", PaymentTopics.Payments);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(stoppingToken);
                if (result?.Message?.Value == null) continue;

                var envelope = result.Message.Value;
                
                if (envelope.EventType != "PaymentRequested")
                {
                    logger.LogDebug("Skipping event type {EventType}", envelope.EventType);
                    continue;
                }
                
                if (string.IsNullOrEmpty(envelope.OrderId)) continue;

                logger.LogInformation("Received PaymentRequested event for order {OrderId}, Amount: {Amount}",
                    envelope.OrderId, envelope.Amount);

                using var scope = serviceProvider.CreateScope();
                var paymentService = scope.ServiceProvider.GetRequiredService<IPaymentService>();

                var request = new ProcessPaymentRequest
                {
                    OrderId = envelope.OrderId!,
                    CustomerId = envelope.CustomerId ?? string.Empty,
                    Amount = envelope.Amount ?? 0,
                    Method = PaymentMethod.CreditCard
                };

                await paymentService.ProcessPaymentAsync(request);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error processing payment request");
                await Task.Delay(1000, stoppingToken);
            }
        }

        logger.LogInformation("Payment request consumer stopped");
    }
}
