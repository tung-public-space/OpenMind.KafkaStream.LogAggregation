using Order.API.Services;
using Shared.Kafka;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(c =>
{
    c.SwaggerDoc("v1", new() { Title = "Order API", Version = "v1" });
});

// Configure Kafka settings
var kafkaSettings = new KafkaSettings
{
    BootstrapServers = builder.Configuration.GetValue<string>("Kafka:BootstrapServers") ?? "localhost:9092",
    GroupId = "order-service"
};
builder.Services.AddSingleton(kafkaSettings);

// Register Order service
builder.Services.AddSingleton<IOrderService, OrderService>();

// Register background service for consuming payment events
builder.Services.AddHostedService<PaymentEventConsumerService>();

var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.UseHttpsRedirection();
app.UseAuthorization();
app.MapControllers();

app.Run();
