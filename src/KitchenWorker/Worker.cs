using System.Text;
using System.Text.Json;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace KitchenWorker;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly IConfiguration _configuration;

    public Worker(
        ILogger<Worker> logger,
        IConfiguration configuration)
    {
        _logger = logger;
        _configuration = configuration;
    }

    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        var username = _configuration["RabbitMQ:Username"];
        var password = _configuration["RabbitMQ:Password"];

        if (string.IsNullOrWhiteSpace(username) ||
            string.IsNullOrWhiteSpace(password))
        {
            throw new InvalidOperationException(
                "RabbitMQ credentials are not configured.");
        }

        var connectionString = _configuration
            .GetConnectionString("DefaultConnection")
            ?? throw new InvalidOperationException(
                "PostgreSQL connection string is missing.");

        var factory = new ConnectionFactory
        {
            HostName = _configuration["RabbitMQ:Host"] ?? "localhost",
            Port = int.Parse(_configuration["RabbitMQ:Port"] ?? "5672"),
            UserName = username,
            Password = password
        };

        await using var connection =
            await factory.CreateConnectionAsync(stoppingToken);

        await using var channel =
            await connection.CreateChannelAsync(
                cancellationToken: stoppingToken);

        await channel.QueueDeclareAsync(
            queue: "orders",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        await channel.QueueDeclareAsync(
            queue: "order-status",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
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

                var orderId = json.RootElement
                    .GetProperty("Id")
                    .GetGuid();

                var status = await UpdateOrderStatusAsync(
                    connectionString,
                    orderId,
                    stoppingToken);

                if (status == "Preparing")
                {
                    await PublishStatusAsync(
                        channel,
                        orderId,
                        "Preparing",
                        stoppingToken);

                    _logger.LogInformation(
                        "Don hang {OrderId} da chuyen sang Preparing.",
                        orderId);
                }
                else
                {
                    _logger.LogInformation(
                        "Don hang {OrderId} hien co trang thai {Status}; khong cap nhat lai.",
                        orderId,
                        status);
                }

                await channel.BasicAckAsync(
                    deliveryTag: eventArgs.DeliveryTag,
                    multiple: false);
            }
            catch (Exception ex)
            {
                _logger.LogError(
                    ex,
                    "Loi xu ly don hang. Message se duoc dua lai queue.");

                await channel.BasicNackAsync(
                    deliveryTag: eventArgs.DeliveryTag,
                    multiple: false,
                    requeue: true);
            }
        };

        await channel.BasicConsumeAsync(
            queue: "orders",
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        _logger.LogInformation(
            "Kitchen Worker dang cho don hang...");

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    private static async Task<string> UpdateOrderStatusAsync(
        string connectionString,
        Guid orderId,
        CancellationToken cancellationToken)
    {
        await using var dbConnection =
            new NpgsqlConnection(connectionString);

        await dbConnection.OpenAsync(cancellationToken);

        await using var updateCommand = new NpgsqlCommand(
            """
            UPDATE "Orders"
            SET "Status" = 'Preparing'
            WHERE "Id" = @id AND "Status" = 'Pending'
            """,
            dbConnection);

        updateCommand.Parameters.AddWithValue("id", orderId);

        var rows = await updateCommand.ExecuteNonQueryAsync(
            cancellationToken);

        if (rows > 0)
        {
            return "Preparing";
        }

        await using var checkCommand = new NpgsqlCommand(
            """
            SELECT "Status"
            FROM "Orders"
            WHERE "Id" = @id
            """,
            dbConnection);

        checkCommand.Parameters.AddWithValue("id", orderId);

        var result = await checkCommand.ExecuteScalarAsync(
            cancellationToken);

        if (result is null)
        {
            throw new InvalidOperationException(
                $"Khong tim thay don hang {orderId}.");
        }

        return result.ToString()!;
    }

    private static async Task PublishStatusAsync(
        IChannel channel,
        Guid orderId,
        string status,
        CancellationToken cancellationToken)
    {
        var message = new
        {
            EventType = "OrderStatusChanged",
            OrderId = orderId.ToString(),
            Status = status,
            UpdatedAt = DateTime.UtcNow
        };

        var body = Encoding.UTF8.GetBytes(
            JsonSerializer.Serialize(message));

        var properties = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json"
        };

        await channel.BasicPublishAsync(
            exchange: "",
            routingKey: "order-status",
            mandatory: true,
            basicProperties: properties,
            body: body,
            cancellationToken: cancellationToken);
    }
}
