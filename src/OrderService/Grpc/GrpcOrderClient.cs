
using Grpc.Net.Client;
using GrpcOrderService;

namespace OrderService.Grpc;

public class GrpcOrderClient : IDisposable
{
    private readonly GrpcChannel _channel;
    private readonly OrderProcessor.OrderProcessorClient _client;

    public GrpcOrderClient(IConfiguration configuration)
    {
        var address = configuration["GrpcSettings:Address"]
            ?? "http://localhost:5292";

        _channel = GrpcChannel.ForAddress(address);
        _client = new OrderProcessor.OrderProcessorClient(_channel);
    }

    public async Task<ValidateOrderReply> ValidateOrderAsync(
        IEnumerable<(int MenuItemId, int Quantity)> items,
        CancellationToken cancellationToken = default)
    {
        var request = new ValidateOrderRequest();

        foreach (var item in items)
        {
            request.Items.Add(new GrpcOrderService.OrderItem
            {
                MenuItemId = item.MenuItemId,
                Quantity = item.Quantity
            });
        }

        return await _client.ValidateOrderAsync(
            request,
            deadline: DateTime.UtcNow.AddSeconds(5),
            cancellationToken: cancellationToken);
    }

    public void Dispose()
    {
        _channel.Dispose();
    }
}
