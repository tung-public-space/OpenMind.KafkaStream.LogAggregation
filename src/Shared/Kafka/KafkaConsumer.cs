using Confluent.Kafka;
using Newtonsoft.Json;

namespace Shared.Kafka;

public interface IKafkaConsumer<TValue> : IDisposable
{
    void Subscribe(string topic);
    void Subscribe(IEnumerable<string> topics);
    ConsumeResult<string, TValue>? Consume(CancellationToken cancellationToken);
    void Commit();
}

public class KafkaConsumer<TValue> : IKafkaConsumer<TValue>
{
    private readonly IConsumer<string, string> _consumer;
    private readonly JsonSerializerSettings _jsonSettings;

    public KafkaConsumer(KafkaSettings settings)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = settings.BootstrapServers,
            GroupId = settings.GroupId,
            AutoOffsetReset = Enum.Parse<AutoOffsetReset>(settings.AutoOffsetReset, true),
            EnableAutoCommit = settings.EnableAutoCommit,
            AutoCommitIntervalMs = settings.AutoCommitIntervalMs
        };

        _consumer = new ConsumerBuilder<string, string>(config).Build();
        _jsonSettings = new JsonSerializerSettings
        {
            DateFormatHandling = DateFormatHandling.IsoDateFormat
        };
    }

    public void Subscribe(string topic)
    {
        _consumer.Subscribe(topic);
    }

    public void Subscribe(IEnumerable<string> topics)
    {
        _consumer.Subscribe(topics);
    }

    public ConsumeResult<string, TValue>? Consume(CancellationToken cancellationToken)
    {
        try
        {
            var result = _consumer.Consume(cancellationToken);
            if (result == null) return null;

            var value = JsonConvert.DeserializeObject<TValue>(result.Message.Value, _jsonSettings);
            
            return new ConsumeResult<string, TValue>
            {
                Message = new Message<string, TValue>
                {
                    Key = result.Message.Key,
                    Value = value!,
                    Timestamp = result.Message.Timestamp
                },
                Topic = result.Topic,
                Partition = result.Partition,
                Offset = result.Offset,
                IsPartitionEOF = result.IsPartitionEOF
            };
        }
        catch (ConsumeException)
        {
            return null;
        }
    }

    public void Commit()
    {
        _consumer.Commit();
    }

    public void Dispose()
    {
        _consumer?.Close();
        _consumer?.Dispose();
    }
}
