using Microsoft.EntityFrameworkCore;
using OrderService.Data;
using OrderService.Models;

namespace BookGraphqlApi.GraphQL;

public class Query
{
    public async Task<List<Order>> GetOrders(
        [Service] OrderDbContext db)
    {
        return await db.Orders
            .Include(o => o.Items)
            .AsNoTracking()
            .OrderByDescending(o => o.CreatedAt)
            .ToListAsync();
    }

    public async Task<Order?> GetOrder(
        Guid id,
        [Service] OrderDbContext db)
    {
        return await db.Orders
            .Include(o => o.Items)
            .AsNoTracking()
            .FirstOrDefaultAsync(o => o.Id == id);
    }
}