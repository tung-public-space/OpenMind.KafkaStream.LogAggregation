# Test script for Kafka Streams Microservices
# Run this after starting the services with docker-compose up

Write-Host "🚀 Testing Kafka Streams Microservices" -ForegroundColor Cyan
Write-Host "======================================" -ForegroundColor Cyan

# Wait for services to be ready
Write-Host "`n⏳ Waiting for services to be ready..." -ForegroundColor Yellow
Start-Sleep -Seconds 5

$orderApiUrl = "http://localhost:5001"
$paymentApiUrl = "http://localhost:5002"

# Test 1: Create multiple orders
Write-Host "`n📦 Creating test orders..." -ForegroundColor Green

$orders = @()
for ($i = 1; $i -le 10; $i++) {
    $orderRequest = @{
        customerId = "customer-$($i % 3 + 1)"
        items = @(
            @{
                productId = "prod-$i"
                productName = "Test Product $i"
                quantity = Get-Random -Minimum 1 -Maximum 5
                unitPrice = [math]::Round((Get-Random -Minimum 10 -Maximum 100), 2)
            }
        )
    } | ConvertTo-Json -Depth 3

    try {
        $response = Invoke-RestMethod -Uri "$orderApiUrl/api/orders" -Method Post -Body $orderRequest -ContentType "application/json"
        $orders += $response
        Write-Host "  ✓ Created order: $($response.orderId) - Amount: `$$($response.totalAmount)" -ForegroundColor DarkGreen
    }
    catch {
        Write-Host "  ✗ Failed to create order: $_" -ForegroundColor Red
    }
    
    # Small delay between orders
    Start-Sleep -Milliseconds 200
}

Write-Host "`n📋 Created $($orders.Count) orders" -ForegroundColor Green

# Test 2: Get all orders
Write-Host "`n📃 Fetching all orders..." -ForegroundColor Green
try {
    $allOrders = Invoke-RestMethod -Uri "$orderApiUrl/api/orders" -Method Get
    Write-Host "  ✓ Found $($allOrders.Count) orders" -ForegroundColor DarkGreen
}
catch {
    Write-Host "  ✗ Failed to fetch orders: $_" -ForegroundColor Red
}

# Test 3: Get all payments
Write-Host "`n💳 Fetching all payments..." -ForegroundColor Green
Start-Sleep -Seconds 2  # Wait for payments to be processed
try {
    $allPayments = Invoke-RestMethod -Uri "$paymentApiUrl/api/payments" -Method Get
    Write-Host "  ✓ Found $($allPayments.Count) payments" -ForegroundColor DarkGreen
    
    $completed = ($allPayments | Where-Object { $_.status -eq 2 }).Count
    $failed = ($allPayments | Where-Object { $_.status -eq 3 }).Count
    Write-Host "     - Completed: $completed" -ForegroundColor DarkGreen
    Write-Host "     - Failed: $failed" -ForegroundColor DarkYellow
}
catch {
    Write-Host "  ✗ Failed to fetch payments: $_" -ForegroundColor Red
}

# Summary
Write-Host "`n📊 Summary" -ForegroundColor Cyan
Write-Host "==========" -ForegroundColor Cyan
Write-Host "Check the following to see the streaming in action:" -ForegroundColor White
Write-Host "  1. Kafka UI: http://localhost:8080" -ForegroundColor Gray
Write-Host "     - View topics: logs.raw, logs.metrics, orders.*, payments.*" -ForegroundColor Gray
Write-Host "  2. Stream Processor logs: docker-compose logs -f stream-processor" -ForegroundColor Gray
Write-Host "     - See real-time metrics aggregation" -ForegroundColor Gray
Write-Host "  3. Order API Swagger: http://localhost:5001/swagger" -ForegroundColor Gray
Write-Host "  4. Payment API Swagger: http://localhost:5002/swagger" -ForegroundColor Gray

Write-Host "`n✅ Test completed!" -ForegroundColor Green
