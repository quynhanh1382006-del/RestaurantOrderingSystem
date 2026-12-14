using Grpc.Core;

namespace GrpcOrderService.Services;

public class OrderProcessorService : OrderProcessor.OrderProcessorBase
{
    private static readonly Dictionary<int, decimal> MenuPrices = new()
    {
        { 1, 45000m },
        { 2, 50000m },
        { 3, 40000m },
        { 4, 25000m }
    };

    public override Task<ValidateOrderReply> ValidateOrder(
        ValidateOrderRequest request,
        ServerCallContext context)
    {
        decimal total = 0;

        foreach (var item in request.Items)
        {
            if (!MenuPrices.TryGetValue(item.MenuItemId, out var price))
            {
                return Task.FromResult(new ValidateOrderReply
                {
                    IsValid = false,
                    Message = $"Khong ton tai mon an ID {item.MenuItemId}",
                    Total = 0
                });
            }

            if (item.Quantity <= 0)
            {
                return Task.FromResult(new ValidateOrderReply
                {
                    IsValid = false,
                    Message = "So luong phai lon hon 0",
                    Total = 0
                });
            }

            total += price * item.Quantity;
        }

        if (request.Items.Count == 0)
        {
            return Task.FromResult(new ValidateOrderReply
            {
                IsValid = false,
                Message = "Don hang phai co it nhat mot mon",
                Total = 0
            });
        }

        return Task.FromResult(new ValidateOrderReply
        {
            IsValid = true,
            Message = "Don hang hop le",
            Total = (double)total
        });
    }
}