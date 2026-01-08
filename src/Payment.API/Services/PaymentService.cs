using Payment.API.Models;
using Payment.Contract;
using Shared.Kafka;
using PaymentModel = Payment.API.Models.Payment;

namespace Payment.API.Services;

public interface IPaymentService
{
    Task<PaymentModel> ProcessPaymentAsync(ProcessPaymentRequest request);
    Task<PaymentModel?> GetPaymentAsync(string paymentId);
    Task<PaymentModel?> GetPaymentByOrderAsync(string orderId);
    Task<IEnumerable<PaymentModel>> GetPaymentsByCustomerAsync(string customerId);
    Task<IEnumerable<PaymentModel>> GetAllPaymentsAsync();
    Task<PaymentModel?> RefundPaymentAsync(string paymentId);
}

public class PaymentService : IPaymentService, IDisposable
{
    private readonly Dictionary<string, PaymentModel> _payments = new();
    private readonly IKafkaProducer<PaymentProcessedEvent> _paymentProducer;
    private readonly ILogEventProducer _logProducer;
    private readonly ILogger<PaymentService> _logger;
    private readonly Random _random = new();

    public PaymentService(
        KafkaSettings kafkaSettings,
        ILogger<PaymentService> logger)
    {
        _paymentProducer = new KafkaProducer<PaymentProcessedEvent>(kafkaSettings);
        _logProducer = new LogEventProducer(kafkaSettings, "payment-service");
        _logger = logger;
    }

    public async Task<PaymentModel> ProcessPaymentAsync(ProcessPaymentRequest request)
    {
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        
        try
        {
            var payment = new PaymentModel
            {
                OrderId = request.OrderId,
                CustomerId = request.CustomerId,
                Amount = request.Amount,
                Method = request.Method,
                Status = PaymentStatus.Processing
            };

            _payments[payment.PaymentId] = payment;

            // Simulate payment gateway processing
            await Task.Delay(_random.Next(50, 300));

            // Simulate success/failure (90% success rate)
            var isSuccess = _random.NextDouble() < 0.9;

            if (isSuccess)
            {
                payment.Status = PaymentStatus.Completed;
                payment.TransactionId = $"TXN-{Guid.NewGuid().ToString("N")[..12].ToUpper()}";
                payment.ProcessedAt = DateTime.UtcNow;
            }
            else
            {
                payment.Status = PaymentStatus.Failed;
                payment.FailureReason = GetRandomFailureReason();
                payment.ProcessedAt = DateTime.UtcNow;
            }

            var paymentEvent = new PaymentProcessedEvent { Payment = payment.ToEventData() };
            await _paymentProducer.ProduceAsync(PaymentTopics.Payments, payment.OrderId, paymentEvent);

            stopwatch.Stop();

            if (isSuccess)
            {
                await _logProducer.PublishInfoAsync(
                    "payment-service",
                    $"Payment processed successfully: {payment.PaymentId}",
                    stopwatch.ElapsedMilliseconds,
                    new Dictionary<string, string>
                    {
                        ["paymentId"] = payment.PaymentId,
                        ["orderId"] = payment.OrderId,
                        ["amount"] = payment.Amount.ToString("F2"),
                        ["transactionId"] = payment.TransactionId ?? ""
                    });
            }
            else
            {
                await _logProducer.PublishErrorAsync(
                    "payment-service",
                    $"Payment failed: {payment.FailureReason}",
                    stopwatch.ElapsedMilliseconds,
                    new Dictionary<string, string>
                    {
                        ["paymentId"] = payment.PaymentId,
                        ["orderId"] = payment.OrderId,
                        ["amount"] = payment.Amount.ToString("F2"),
                        ["failureReason"] = payment.FailureReason ?? ""
                    });
            }

            _logger.LogInformation("Payment {PaymentId} processed with status {Status}", 
                payment.PaymentId, payment.Status);

            return payment;
        }
        catch (Exception ex)
        {
            stopwatch.Stop();
            
            await _logProducer.PublishErrorAsync(
                "payment-service",
                $"Payment processing error: {ex.Message}",
                stopwatch.ElapsedMilliseconds,
                new Dictionary<string, string>
                {
                    ["orderId"] = request.OrderId,
                    ["exception"] = ex.GetType().Name
                });

            _logger.LogError(ex, "Failed to process payment for order {OrderId}", request.OrderId);
            throw;
        }
    }

    public async Task<PaymentModel?> GetPaymentAsync(string paymentId)
    {
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        
        _payments.TryGetValue(paymentId, out var payment);
        
        stopwatch.Stop();
        
        if (payment != null)
        {
            await _logProducer.PublishInfoAsync(
                "payment-service",
                $"Payment retrieved: {paymentId}",
                stopwatch.ElapsedMilliseconds,
                new Dictionary<string, string> { ["paymentId"] = paymentId });
        }
        else
        {
            await _logProducer.PublishWarnAsync(
                "payment-service",
                $"Payment not found: {paymentId}",
                stopwatch.ElapsedMilliseconds,
                new Dictionary<string, string> { ["paymentId"] = paymentId });
        }
        
        return payment;
    }

    public async Task<PaymentModel?> GetPaymentByOrderAsync(string orderId)
    {
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        
        var payment = _payments.Values.FirstOrDefault(p => p.OrderId == orderId);
        
        stopwatch.Stop();
        
        await _logProducer.PublishInfoAsync(
            "payment-service",
            $"Payment lookup by order: {orderId}, found: {payment != null}",
            stopwatch.ElapsedMilliseconds,
            new Dictionary<string, string> { ["orderId"] = orderId });
        
        return payment;
    }

    public async Task<IEnumerable<PaymentModel>> GetPaymentsByCustomerAsync(string customerId)
    {
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        
        var payments = _payments.Values.Where(p => p.CustomerId == customerId).ToList();
        
        stopwatch.Stop();
        
        await _logProducer.PublishInfoAsync(
            "payment-service",
            $"Retrieved {payments.Count} payments for customer: {customerId}",
            stopwatch.ElapsedMilliseconds,
            new Dictionary<string, string>
            {
                ["customerId"] = customerId,
                ["paymentCount"] = payments.Count.ToString()
            });
        
        return payments;
    }

    public async Task<IEnumerable<PaymentModel>> GetAllPaymentsAsync()
    {
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        var payments = _payments.Values.ToList();
        stopwatch.Stop();
        
        await _logProducer.PublishInfoAsync(
            "payment-service",
            $"Retrieved all payments: {payments.Count}",
            stopwatch.ElapsedMilliseconds,
            new Dictionary<string, string> { ["paymentCount"] = payments.Count.ToString() });
        
        return payments;
    }

    public async Task<PaymentModel?> RefundPaymentAsync(string paymentId)
    {
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        
        try
        {
            if (!_payments.TryGetValue(paymentId, out var payment))
            {
                stopwatch.Stop();
                await _logProducer.PublishWarnAsync(
                    "payment-service",
                    $"Cannot refund - payment not found: {paymentId}",
                    stopwatch.ElapsedMilliseconds,
                    new Dictionary<string, string> { ["paymentId"] = paymentId });
                return null;
            }

            if (payment.Status != PaymentStatus.Completed)
            {
                stopwatch.Stop();
                await _logProducer.PublishWarnAsync(
                    "payment-service",
                    $"Cannot refund payment in status: {payment.Status}",
                    stopwatch.ElapsedMilliseconds,
                    new Dictionary<string, string>
                    {
                        ["paymentId"] = paymentId,
                        ["currentStatus"] = payment.Status.ToString()
                    });
                return null;
            }

            // Simulate refund processing
            await Task.Delay(_random.Next(30, 150));

            payment.Status = PaymentStatus.Refunded;

            // Publish refund event to unified payments topic
            var paymentEvent = new PaymentProcessedEvent { Payment = payment.ToEventData() };
            await _paymentProducer.ProduceAsync(PaymentTopics.Payments, payment.OrderId, paymentEvent);

            stopwatch.Stop();

            await _logProducer.PublishInfoAsync(
                "payment-service",
                $"Payment refunded: {paymentId}",
                stopwatch.ElapsedMilliseconds,
                new Dictionary<string, string>
                {
                    ["paymentId"] = paymentId,
                    ["orderId"] = payment.OrderId,
                    ["amount"] = payment.Amount.ToString("F2")
                });

            _logger.LogInformation("Payment {PaymentId} refunded", paymentId);
            return payment;
        }
        catch (Exception ex)
        {
            stopwatch.Stop();
            
            await _logProducer.PublishErrorAsync(
                "payment-service",
                $"Refund processing error: {ex.Message}",
                stopwatch.ElapsedMilliseconds,
                new Dictionary<string, string>
                {
                    ["paymentId"] = paymentId,
                    ["exception"] = ex.GetType().Name
                });

            throw;
        }
    }

    private string GetRandomFailureReason()
    {
        var reasons = new[]
        {
            "Insufficient funds",
            "Card declined",
            "Invalid card number",
            "Card expired",
            "Transaction limit exceeded",
            "Fraud detection triggered",
            "Network timeout",
            "Gateway unavailable"
        };
        return reasons[_random.Next(reasons.Length)];
    }

    public void Dispose()
    {
        _paymentProducer?.Dispose();
        _logProducer?.Dispose();
    }
}
