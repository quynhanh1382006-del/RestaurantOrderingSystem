using System.Text;
using System.Text.Json;
using RabbitMQ.Client;

namespace OrderService.Messaging;

public class RabbitMqPublisher
{
    private readonly IConfiguration _configuration;

    private const string EventsExchange = "restaurant.events";

    public RabbitMqPublisher(IConfiguration configuration)
    {
        _configuration = configuration;
    }

    private ConnectionFactory CreateFactory()
    {
        var username = _configuration["RabbitMQ:Username"];
        var password = _configuration["RabbitMQ:Password"];

        if (string.IsNullOrWhiteSpace(username) ||
            string.IsNullOrWhiteSpace(password))
        {
            throw new InvalidOperationException(
                "RabbitMQ credentials are not configured.");
        }

        return new ConnectionFactory
        {
            HostName = _configuration["RabbitMQ:Host"] ?? "localhost",
            Port = int.Parse(_configuration["RabbitMQ:Port"] ?? "5672"),
            UserName = username,
            Password = password
        };
    }

    // Week 6: Queue orders
    public Task PublishOrderCreatedAsync(object orderEvent)
    {
        return PublishAsync("orders", orderEvent);
    }

    // Week 6: Queue order-status
    public Task PublishOrderStatusAsync(Guid orderId, string status)
    {
        return PublishAsync("order-status", new
        {
            EventType = "OrderStatusChanged",
            OrderId = orderId.ToString(),
            Status = status,
            UpdatedAt = DateTime.UtcNow
        });
    }

    // Week 7: Topic Exchange
    public async Task PublishOrderProcessedAsync(
        Guid orderId,
        string status)
    {
        var message = new
        {
            EventId = Guid.NewGuid(),
            EventType = "OrderProcessed",
            OrderId = orderId.ToString(),
            Status = status,
            OccurredAtUtc = DateTime.UtcNow
        };

        await PublishToExchangeAsync(
            EventsExchange,
            "order.processed",
            message);
    }

    private async Task PublishAsync(string queueName, object message)
    {
        var factory = CreateFactory();

        await using var connection = await factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: queueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null);

        var body = Encoding.UTF8.GetBytes(
            JsonSerializer.Serialize(message));

        var properties = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json"
        };

        await channel.BasicPublishAsync(
            exchange: "",
            routingKey: queueName,
            mandatory: true,
            basicProperties: properties,
            body: body);
    }

    private async Task PublishToExchangeAsync(
        string exchangeName,
        string routingKey,
        object message)
    {
        var factory = CreateFactory();

        await using var connection = await factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: exchangeName,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            arguments: null);

        var body = Encoding.UTF8.GetBytes(
            JsonSerializer.Serialize(message));

        var properties = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json"
        };

        await channel.BasicPublishAsync(
            exchange: exchangeName,
            routingKey: routingKey,
            mandatory: true,
            basicProperties: properties,
            body: body);
    }
}
