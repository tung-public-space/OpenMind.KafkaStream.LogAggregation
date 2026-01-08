using Microsoft.AspNetCore.Mvc;
using Payment.API.Models;
using Payment.API.Services;
using Payment.Contract;
using PaymentModel = Payment.API.Models.Payment;

namespace Payment.API.Controllers;

[ApiController]
[Route("api/[controller]")]
public class PaymentsController(IPaymentService paymentService, ILogger<PaymentsController> logger) : ControllerBase
{
    [HttpPost]
    public async Task<ActionResult<PaymentModel>> ProcessPayment([FromBody] ProcessPaymentRequest request)
    {
        if (string.IsNullOrEmpty(request.OrderId))
        {
            return BadRequest("OrderId is required");
        }

        if (request.Amount <= 0)
        {
            return BadRequest("Amount must be greater than 0");
        }

        try
        {
            var payment = await paymentService.ProcessPaymentAsync(request);
            return CreatedAtAction(nameof(GetPayment), new { id = payment.PaymentId }, payment);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to process payment");
            return StatusCode(500, "Failed to process payment");
        }
    }

    [HttpGet("{id}")]
    public async Task<ActionResult<PaymentModel>> GetPayment(string id)
    {
        var payment = await paymentService.GetPaymentAsync(id);
        if (payment == null)
        {
            return NotFound();
        }
        return Ok(payment);
    }

    [HttpGet("order/{orderId}")]
    public async Task<ActionResult<PaymentModel>> GetPaymentByOrder(string orderId)
    {
        var payment = await paymentService.GetPaymentByOrderAsync(orderId);
        if (payment == null)
        {
            return NotFound();
        }
        return Ok(payment);
    }

    [HttpGet("customer/{customerId}")]
    public async Task<ActionResult<IEnumerable<PaymentModel>>> GetPaymentsByCustomer(string customerId)
    {
        var payments = await paymentService.GetPaymentsByCustomerAsync(customerId);
        return Ok(payments);
    }

    [HttpGet]
    public async Task<ActionResult<IEnumerable<PaymentModel>>> GetAllPayments()
    {
        var payments = await paymentService.GetAllPaymentsAsync();
        return Ok(payments);
    }

    [HttpPost("{id}/refund")]
    public async Task<ActionResult<PaymentModel>> RefundPayment(string id)
    {
        var payment = await paymentService.RefundPaymentAsync(id);
        if (payment == null)
        {
            return NotFound("Payment not found or cannot be refunded");
        }
        return Ok(payment);
    }
}
