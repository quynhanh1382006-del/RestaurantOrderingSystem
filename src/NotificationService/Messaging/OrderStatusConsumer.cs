
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR;
using NotificationService.Hubs;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace NotificationService.Messaging;

public class OrderStatusConsumer : BackgroundService
{
    private readonly IConfiguration _configuration;
    private readonly IHubContext<NotificationHub> _hubContext;
    private readonly ILogger<OrderStatusConsumer> _logger;

    private const string EventsExchange = "restaurant.events";
    private const string ProcessedQueue = "notification.orders.processed";
    private const string ProcessedRoutingKey = "order.processed";

    public OrderStatusConsumer(
        IConfiguration configuration,
        IHubContext<NotificationHub> hubContext,
        ILogger<OrderStatusConsumer> logger)
    {
        _configuration = configuration;
        _hubContext = hubContext;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        var username = _configuration["RabbitMQ:Username"];
        var password = _configuration["RabbitMQ:Password"];
        var host = _configuration["RabbitMQ:Host"];
        var port = _configuration["RabbitMQ:Port"];

        // Chi log do dai password, khong log password that.
        _logger.LogInformation(
            "RabbitMQ config: Environment={Environment}, Host={Host}, Port={Port}, Username={Username}, PasswordLength={PasswordLength}",
            Environment.GetEnvironmentVariable("ASPNETCORE_ENVIRONMENT"),
            host,
            port,
            username,
            password?.Length ?? 0);

        if (string.IsNullOrWhiteSpace(username) ||
            string.IsNullOrWhiteSpace(password))
        {
            throw new InvalidOperationException(
                "RabbitMQ credentials are not configured.");
        }

        var factory = new ConnectionFactory
        {
            HostName = host ?? "localhost",
            Port = int.Parse(port ?? "5672"),
            UserName = username,
            Password = password
        };

        _logger.LogInformation("Dang ket noi RabbitMQ...");

        await using var connection =
            await factory.CreateConnectionAsync(stoppingToken);

        _logger.LogInformation("Da ket noi RabbitMQ thanh cong.");

        await using var channel =
            await connection.CreateChannelAsync(
                cancellationToken: stoppingToken);

        // Week 6: Queue cu.
        await channel.QueueDeclareAsync(
            queue: "order-status",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        // Week 7: Topic Exchange.
        await channel.ExchangeDeclareAsync(
            exchange: EventsExchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        // Week 7: Queue rieng cua NotificationService.
        await channel.QueueDeclareAsync(
            queue: ProcessedQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        await channel.QueueBindAsync(
            queue: ProcessedQueue,
            exchange: EventsExchange,
            routingKey: ProcessedRoutingKey,
            cancellationToken: stoppingToken);

        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false,
            cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            try
            {
                var message = Encoding.UTF8.GetString(
                    eventArgs.Body.ToArray());

                using var json = JsonDocument.Parse(message);

                var root = json.RootElement;

                var orderId = root
                    .GetProperty("OrderId")
                    .GetString();

                var status = root
                    .GetProperty("Status")
                    .GetString();

                if (string.IsNullOrWhiteSpace(orderId) ||
                    string.IsNullOrWhiteSpace(status))
                {
                    throw new InvalidOperationException(
                        "Thong diep khong hop le.");
                }

                var eventType = root.TryGetProperty(
                    "EventType", out var eventTypeElement)
                    ? eventTypeElement.GetString()
                    : "OrderStatusChanged";

                var eventId = root.TryGetProperty(
                    "EventId", out var eventIdElement)
                    ? eventIdElement.ToString()
                    : null;

                var notification = new
                {
                    EventId = eventId,
                    EventType = eventType,
                    OrderId = orderId,
                    Status = status
                };

                // Gui thong bao cho client trong group cua don hang.
                await _hubContext.Clients
                    .Group($"order:{orderId}")
                    .SendAsync(
                        "OrderStatusChanged",
                        notification,
                        stoppingToken);

                _logger.LogInformation(
                    "Da gui thong bao {EventType} cho don {OrderId}: {Status}",
                    eventType,
                    orderId,
                    status);

                // ACK sau khi gui thanh cong.
                await channel.BasicAckAsync(
                    eventArgs.DeliveryTag,
                    false,
                    stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(
                    ex,
                    "Loi xu ly thong bao. Message se duoc dua lai queue.");

                await channel.BasicNackAsync(
                    eventArgs.DeliveryTag,
                    false,
                    true,
                    stoppingToken);
            }
        };

        // Consume queue tuan 6.
        await channel.BasicConsumeAsync(
            queue: "order-status",
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        // Consume queue Pub/Sub tuan 7.
        await channel.BasicConsumeAsync(
            queue: ProcessedQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        _logger.LogInformation(
            "NotificationService dang lang nghe order-status va {Queue}.",
            ProcessedQueue);

        await Task.Delay(
            Timeout.Infinite,
            stoppingToken);
    }
}
