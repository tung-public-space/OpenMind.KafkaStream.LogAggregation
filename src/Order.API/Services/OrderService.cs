using Order.API.Models;
using Order.Contract;
using Payment.Contract;
using Shared.Kafka;
using OrderModel = Order.API.Models.Order;

namespace Order.API.Services;

public interface IOrderService
{
    Task<OrderModel> CreateOrderAsync(CreateOrderRequest request);
    Task<OrderModel?> GetOrderAsync(string orderId);
    Task<IEnumerable<OrderModel>> GetOrdersByCustomerAsync(string customerId);
    Task<OrderModel?> UpdateOrderStatusAsync(string orderId, OrderStatus newStatus);
    Task<IEnumerable<OrderModel>> GetAllOrdersAsync();
}

public class OrderService(KafkaSettings kafkaSettings, ILogger<OrderService> logger) : IOrderService, IDisposable
{
    private readonly Dictionary<string, OrderModel> _orders = new();
    private readonly IKafkaProducer<OrderCreatedEvent> _orderCreatedProducer = new KafkaProducer<OrderCreatedEvent>(kafkaSettings);
    private readonly IKafkaProducer<OrderStatusChangedEvent> _orderStatusProducer = new KafkaProducer<OrderStatusChangedEvent>(kafkaSettings);
    private readonly IKafkaProducer<PaymentRequestedEvent> _paymentRequestProducer = new KafkaProducer<PaymentRequestedEvent>(kafkaSettings);
    private readonly ILogEventProducer _logProducer = new LogEventProducer(kafkaSettings, "order-service");
    private readonly Random _random = new();

    public async Task<OrderModel> CreateOrderAsync(CreateOrderRequest request)
    {
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        
        try
        {
            var order = new OrderModel
            {
                CustomerId = request.CustomerId,
                Items = request.Items.Select(i => new OrderItem
                {
                    ProductId = i.ProductId,
                    ProductName = i.ProductName,
                    Quantity = i.Quantity,
                    UnitPrice = i.UnitPrice
                }).ToList(),
                Status = OrderStatus.Pending
            };

            order.TotalAmount = order.Items.Sum(i => i.TotalPrice);
            _orders[order.OrderId] = order;

            // Simulate some processing time
            await Task.Delay(_random.Next(10, 100));

            var orderCreatedEvent = new OrderCreatedEvent { Order = order.ToEventData() };
            await _orderCreatedProducer.ProduceAsync(Order.Contract.OrderTopics.Orders, order.OrderId, orderCreatedEvent);

            var paymentRequest = new PaymentRequestedEvent
            {
                OrderId = order.OrderId,
                CustomerId = order.CustomerId,
                Amount = order.TotalAmount
            };
            await _paymentRequestProducer.ProduceAsync(Payment.Contract.PaymentTopics.Payments, order.OrderId, paymentRequest);

            order.Status = OrderStatus.PaymentPending;

            stopwatch.Stop();

            // Log successful operation
            await _logProducer.PublishInfoAsync(
                "order-service",
                $"Order created: {order.OrderId}",
                stopwatch.ElapsedMilliseconds,
                new Dictionary<string, string>
                {
                    ["orderId"] = order.OrderId,
                    ["customerId"] = order.CustomerId,
                    ["totalAmount"] = order.TotalAmount.ToString("F2"),
                    ["itemCount"] = order.Items.Count.ToString()
                });

            logger.LogInformation("Order {OrderId} created successfully", order.OrderId);
            return order;
        }
        catch (Exception ex)
        {
            stopwatch.Stop();
            
            await _logProducer.PublishErrorAsync(
                "order-service",
                $"Failed to create order: {ex.Message}",
                stopwatch.ElapsedMilliseconds,
                new Dictionary<string, string>
                {
                    ["customerId"] = request.CustomerId,
                    ["exception"] = ex.GetType().Name
                });

            logger.LogError(ex, "Failed to create order");
            throw;
        }
    }

    public async Task<OrderModel?> GetOrderAsync(string orderId)
    {
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        
        _orders.TryGetValue(orderId, out var order);
        
        stopwatch.Stop();
        
        if (order != null)
        {
            await _logProducer.PublishInfoAsync(
                "order-service",
                $"Order retrieved: {orderId}",
                stopwatch.ElapsedMilliseconds,
                new Dictionary<string, string> { ["orderId"] = orderId });
        }
        else
        {
            await _logProducer.PublishWarnAsync(
                "order-service",
                $"Order not found: {orderId}",
                stopwatch.ElapsedMilliseconds,
                new Dictionary<string, string> { ["orderId"] = orderId });
        }
        
        return order;
    }

    public async Task<IEnumerable<OrderModel>> GetOrdersByCustomerAsync(string customerId)
    {
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        
        var orders = _orders.Values.Where(o => o.CustomerId == customerId).ToList();
        
        stopwatch.Stop();
        
        await _logProducer.PublishInfoAsync(
            "order-service",
            $"Retrieved {orders.Count} orders for customer: {customerId}",
            stopwatch.ElapsedMilliseconds,
            new Dictionary<string, string>
            {
                ["customerId"] = customerId,
                ["orderCount"] = orders.Count.ToString()
            });
        
        return orders;
    }

    public async Task<OrderModel?> UpdateOrderStatusAsync(string orderId, OrderStatus newStatus)
    {
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        
        try
        {
            if (!_orders.TryGetValue(orderId, out var order))
            {
                stopwatch.Stop();
                await _logProducer.PublishWarnAsync(
                    "order-service",
                    $"Cannot update status - order not found: {orderId}",
                    stopwatch.ElapsedMilliseconds,
                    new Dictionary<string, string> { ["orderId"] = orderId });
                return null;
            }

            var previousStatus = order.Status;
            order.Status = newStatus;
            order.UpdatedAt = DateTime.UtcNow;

            // Publish status changed event
            var statusChangedEvent = new OrderStatusChangedEvent
            {
                OrderId = orderId,
                PreviousStatus = previousStatus,
                NewStatus = newStatus
            };
            await _orderStatusProducer.ProduceAsync(Order.Contract.OrderTopics.Orders, orderId, statusChangedEvent);

            stopwatch.Stop();

            await _logProducer.PublishInfoAsync(
                "order-service",
                $"Order status updated: {orderId} ({previousStatus} -> {newStatus})",
                stopwatch.ElapsedMilliseconds,
                new Dictionary<string, string>
                {
                    ["orderId"] = orderId,
                    ["previousStatus"] = previousStatus.ToString(),
                    ["newStatus"] = newStatus.ToString()
                });

            logger.LogInformation("Order {OrderId} status changed from {PreviousStatus} to {NewStatus}",
                orderId, previousStatus, newStatus);

            return order;
        }
        catch (Exception ex)
        {
            stopwatch.Stop();
            
            await _logProducer.PublishErrorAsync(
                "order-service",
                $"Failed to update order status: {ex.Message}",
                stopwatch.ElapsedMilliseconds,
                new Dictionary<string, string>
                {
                    ["orderId"] = orderId,
                    ["newStatus"] = newStatus.ToString(),
                    ["exception"] = ex.GetType().Name
                });

            throw;
        }
    }

    public async Task<IEnumerable<OrderModel>> GetAllOrdersAsync()
    {
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        var orders = _orders.Values.ToList();
        stopwatch.Stop();
        
        await _logProducer.PublishInfoAsync(
            "order-service",
            $"Retrieved all orders: {orders.Count}",
            stopwatch.ElapsedMilliseconds,
            new Dictionary<string, string> { ["orderCount"] = orders.Count.ToString() });
        
        return orders;
    }

    public void Dispose()
    {
        _orderCreatedProducer?.Dispose();
        _orderStatusProducer?.Dispose();
        _paymentRequestProducer?.Dispose();
        _logProducer?.Dispose();
    }
}
