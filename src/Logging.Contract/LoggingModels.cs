namespace Logging.Contract;

public class LogEvent
{
    public string Id { get; set; } = Guid.NewGuid().ToString();
    public string Service { get; set; } = string.Empty;
    public string Level { get; set; } = "INFO";
    public string Message { get; set; } = string.Empty;
    public long LatencyMs { get; set; }
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;
    public string TraceId { get; set; } = string.Empty;
    public string SpanId { get; set; } = string.Empty;
    public Dictionary<string, string> Metadata { get; set; } = new();
}

public class ServiceMetrics
{
    public string Service { get; set; } = string.Empty;
    public DateTime WindowStart { get; set; }
    public DateTime WindowEnd { get; set; }
    public long TotalRequests { get; set; }
    public long ErrorCount { get; set; }
    public long WarnCount { get; set; }
    public double ErrorRate { get; set; }
    public double AvgLatencyMs { get; set; }
    public long P50LatencyMs { get; set; }
    public long P95LatencyMs { get; set; }
    public long P99LatencyMs { get; set; }
    public long MinLatencyMs { get; set; }
    public long MaxLatencyMs { get; set; }
}

public class MetricsAggregator
{
    public string Service { get; set; } = string.Empty;
    public long TotalRequests { get; set; }
    public long ErrorCount { get; set; }
    public long WarnCount { get; set; }
    public long TotalLatency { get; set; }
    public List<long> Latencies { get; set; } = new();
    
    public MetricsAggregator Aggregate(LogEvent logEvent)
    {
        TotalRequests++;
        TotalLatency += logEvent.LatencyMs;
        Latencies.Add(logEvent.LatencyMs);
        
        if (logEvent.Level == "ERROR")
            ErrorCount++;
        else if (logEvent.Level == "WARN")
            WarnCount++;
            
        return this;
    }
    
    public ServiceMetrics ToMetrics(DateTime windowStart, DateTime windowEnd)
    {
        var sortedLatencies = Latencies.OrderBy(l => l).ToList();
        
        return new ServiceMetrics
        {
            Service = Service,
            WindowStart = windowStart,
            WindowEnd = windowEnd,
            TotalRequests = TotalRequests,
            ErrorCount = ErrorCount,
            WarnCount = WarnCount,
            ErrorRate = TotalRequests > 0 ? (double)ErrorCount / TotalRequests * 100 : 0,
            AvgLatencyMs = TotalRequests > 0 ? (double)TotalLatency / TotalRequests : 0,
            P50LatencyMs = GetPercentile(sortedLatencies, 50),
            P95LatencyMs = GetPercentile(sortedLatencies, 95),
            P99LatencyMs = GetPercentile(sortedLatencies, 99),
            MinLatencyMs = sortedLatencies.FirstOrDefault(),
            MaxLatencyMs = sortedLatencies.LastOrDefault()
        };
    }
    
    private static long GetPercentile(List<long> sortedValues, int percentile)
    {
        if (sortedValues.Count == 0) return 0;
        
        var index = (int)Math.Ceiling(percentile / 100.0 * sortedValues.Count) - 1;
        return sortedValues[Math.Max(0, Math.Min(index, sortedValues.Count - 1))];
    }
}
