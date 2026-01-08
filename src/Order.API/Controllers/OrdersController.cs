using Microsoft.AspNetCore.Mvc;
using Order.API.Models;
using Order.API.Services;
using OrderModel = Order.API.Models.Order;

namespace Order.API.Controllers;

[ApiController]
[Route("api/[controller]")]
public class OrdersController(IOrderService orderService, ILogger<OrdersController> logger) : ControllerBase
{
    [HttpPost]
    public async Task<ActionResult<OrderModel>> CreateOrder([FromBody] CreateOrderRequest request)
    {
        if (string.IsNullOrEmpty(request.CustomerId))
        {
            return BadRequest("CustomerId is required");
        }

        if (request.Items.Count == 0)
        {
            return BadRequest("At least one item is required");
        }

        try
        {
            var order = await orderService.CreateOrderAsync(request);
            
            return CreatedAtAction(nameof(GetOrder), new { id = order.OrderId }, order);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to create order");
            return StatusCode(500, "Failed to create order");
        }
    }

    [HttpGet("{id}")]
    public async Task<ActionResult<OrderModel>> GetOrder(string id)
    {
        var order = await orderService.GetOrderAsync(id);
        if (order == null)
        {
            return NotFound();
        }
        return Ok(order);
    }

    [HttpGet("customer/{customerId}")]
    public async Task<ActionResult<IEnumerable<OrderModel>>> GetOrdersByCustomer(string customerId)
    {
        var orders = await orderService.GetOrdersByCustomerAsync(customerId);
        return Ok(orders);
    }

    [HttpGet]
    public async Task<ActionResult<IEnumerable<OrderModel>>> GetAllOrders()
    {
        var orders = await orderService.GetAllOrdersAsync();
        return Ok(orders);
    }

    [HttpPatch("{id}/status")]
    public async Task<ActionResult<OrderModel>> UpdateOrderStatus(string id, [FromBody] UpdateOrderStatusRequest request)
    {
        var order = await orderService.UpdateOrderStatusAsync(id, request.Status);
        if (order == null)
        {
            return NotFound();
        }
        return Ok(order);
    }
}
