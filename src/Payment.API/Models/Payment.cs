using Payment.Contract;

namespace Payment.API.Models;

public class Payment
{
    public string PaymentId { get; set; } = Guid.NewGuid().ToString();
    public string OrderId { get; set; } = string.Empty;
    public string CustomerId { get; set; } = string.Empty;
    public decimal Amount { get; set; }
    public string Currency { get; set; } = "USD";
    public PaymentMethod Method { get; set; }
    public PaymentStatus Status { get; set; } = PaymentStatus.Pending;
    public string? TransactionId { get; set; }
    public string? FailureReason { get; set; }
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
    public DateTime? ProcessedAt { get; set; }

    public PaymentData ToEventData() => new()
    {
        PaymentId = PaymentId,
        OrderId = OrderId,
        CustomerId = CustomerId,
        Amount = Amount,
        Currency = Currency,
        Method = Method,
        Status = Status,
        TransactionId = TransactionId,
        FailureReason = FailureReason,
        CreatedAt = CreatedAt,
        ProcessedAt = ProcessedAt
    };
}
