using Payment.API.Services;
using Shared.Kafka;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(c =>
{
    c.SwaggerDoc("v1", new() { Title = "Payment API", Version = "v1" });
});

// Configure Kafka settings
var kafkaSettings = new KafkaSettings
{
    BootstrapServers = builder.Configuration.GetValue<string>("Kafka:BootstrapServers") ?? "localhost:9092",
    GroupId = "payment-service"
};
builder.Services.AddSingleton(kafkaSettings);

// Register Payment service
builder.Services.AddSingleton<IPaymentService, PaymentService>();

// Register background service for consuming payment requests
builder.Services.AddHostedService<PaymentRequestConsumerService>();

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
