using Microsoft.AspNetCore.SignalR;

namespace NotificationService.Hubs;

public class NotificationHub : Hub
{
    public async Task JoinOrderGroup(string orderId)
    {
        if (!Guid.TryParse(orderId, out _))
        {
            throw new HubException("OrderId khong hop le.");
        }

        await Groups.AddToGroupAsync(
            Context.ConnectionId,
            $"order:{orderId}");
    }

    public async Task LeaveOrderGroup(string orderId)
    {
        if (!Guid.TryParse(orderId, out _))
        {
            throw new HubException("OrderId khong hop le.");
        }

        await Groups.RemoveFromGroupAsync(
            Context.ConnectionId,
            $"order:{orderId}");
    }
}
