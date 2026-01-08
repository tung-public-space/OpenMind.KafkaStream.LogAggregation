using Order.Contract;

namespace Order.API.Models;

public class Order
{
    public string OrderId { get; set; } = Guid.NewGuid().ToString();
    public string CustomerId { get; set; } = string.Empty;
    public List<OrderItem> Items { get; set; } = new();
    public decimal TotalAmount { get; set; }
    public OrderStatus Status { get; set; } = OrderStatus.Pending;
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
    public DateTime? UpdatedAt { get; set; }

    public OrderData ToEventData() => new()
    {
        OrderId = OrderId,
        CustomerId = CustomerId,
        Items = Items.Select(i => i.ToEventData()).ToList(),
        TotalAmount = TotalAmount,
        Status = Status,
        CreatedAt = CreatedAt,
        UpdatedAt = UpdatedAt
    };
}

public class OrderItem
{
    public string ProductId { get; set; } = string.Empty;
    public string ProductName { get; set; } = string.Empty;
    public int Quantity { get; set; }
    public decimal UnitPrice { get; set; }
    public decimal TotalPrice => Quantity * UnitPrice;

    public OrderItemData ToEventData() => new()
    {
        ProductId = ProductId,
        ProductName = ProductName,
        Quantity = Quantity,
        UnitPrice = UnitPrice,
        TotalPrice = TotalPrice
    };
}
