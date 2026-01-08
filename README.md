# Log Aggregation & SLO Metrics

Real-world Kafka Streams use cases for **real-time log aggregation and SLO metrics**.

## Architecture

```
+-------------------+     +-------------------+
|   Order Service   |     |  Payment Service  |
|  (JSON logs)      |     |  (JSON logs)      |
+-------------------+     +-------------------+
         |                         |
         v                         v
+------------------------------------------+
|            Kafka (raw logs)              |
|           topic: logs.raw                |
+------------------------------------------+
                    |
                    v
+------------------------------------------+
|        Kafka Streams Processor           |
|------------------------------------------|
| - Parse log fields                       |
| - Group by service                       |
| - Window (1 min tumbling)                |
| - Count errors                           |
| - Compute latency P50/P95/P99            |
| - Maintain state store                   |
+------------------------------------------+
                    |
                    v
+------------------------------------------+
|        Kafka (aggregated metrics)        |
|          topic: logs.metrics             |
+------------------------------------------+
                    |
                    v
+------------------------------------------+
|        Metrics Consumer                  |
| - Log to console                         |
| - Check SLO violations                   |
| - Alert on spikes                        |
+------------------------------------------+
```

## 🔍 Log Event Format

```json
{
  "service": "order-service",
  "level": "INFO",
  "message": "Order created: abc-123",
  "latencyMs": 45,
  "timestamp": "2025-01-08T10:01:32Z",
  "traceId": "abc123...",
  "metadata": {
    "orderId": "abc-123",
    "customerId": "cust-001"
  }
}
```

## 📈 Aggregated Metrics Output

```json
{
  "service": "order-service",
  "windowStart": "2025-01-08T10:01:00Z",
  "windowEnd": "2025-01-08T10:02:00Z",
  "totalRequests": 150,
  "errorCount": 3,
  "errorRate": 2.0,
  "avgLatencyMs": 45.5,
  "p50LatencyMs": 35,
  "p95LatencyMs": 120,
  "p99LatencyMs": 250,
  "minLatencyMs": 10,
  "maxLatencyMs": 450
}
```

## ⚠️ SLO Monitoring

The Stream Processor monitors for SLO violations:
- **Error Rate**: Alert if > 5%
- **P99 Latency**: Alert if > 1000ms
- **Error Spike**: Alert if > 10 errors in 1 minute

## 🧪 Testing the Flow

### 1. Create an Order
```bash
curl -X POST http://localhost:5001/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "cust-001",
    "items": [
      {
        "productId": "prod-001",
        "productName": "Widget",
        "quantity": 2,
        "unitPrice": 29.99
      }
    ]
  }'
```

### 2. Watch the Flow
1. Order Service creates order → publishes to `orders.created`
2. Order Service requests payment → publishes to `payments.requested`
3. Payment Service processes payment → publishes to `payments.processed`
4. Order Service updates order status based on payment result
5. All services log to `logs.raw`
6. Stream Processor aggregates logs → publishes to `logs.metrics`

### 3. View Aggregated Metrics
Check the Stream Processor logs to see real-time aggregated metrics.

## 💡 Why Kafka Streams?
- **Stateful processing**: Remember events within the window
- **Windowing**: Time-based metrics are first-class
- **Auto-scaling**: More partitions → more parallel tasks
- **Fault tolerance**: Automatic recovery with changelog topics
- **Exactly-once**: Prevents double-counting on restarts

## 🛠️ Technologies
- **.NET 9.0** - Microservices
- **Confluent.Kafka** - Kafka client for .NET
- **Streamiz.Kafka.Net** - Kafka Streams for .NET
- **Docker** - Containerization
- **Confluent Platform** - Kafka infrastructure