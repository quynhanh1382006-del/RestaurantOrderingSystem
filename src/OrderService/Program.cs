using OrderService.Messaging;
using Microsoft.EntityFrameworkCore;
using OrderService.Data;
using OrderService.Models;
using OrderService.Grpc;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Identity;
using Microsoft.IdentityModel.Tokens;
using System.IdentityModel.Tokens.Jwt;
using System.Security.Claims;
using System.Text;
using System.Net.Mail;

var builder = WebApplication.CreateBuilder(args);

// RabbitMQ and gRPC
builder.Services.AddSingleton<RabbitMqPublisher>();
builder.Services.AddSingleton<GrpcOrderClient>();

// PostgreSQL
var connectionString = builder.Configuration
    .GetConnectionString("DefaultConnection")
    ?? throw new InvalidOperationException(
        "Khong tim thay chuoi ket noi PostgreSQL.");

builder.Services.AddDbContext<OrderDbContext>(options =>
    options.UseNpgsql(connectionString));

// Password hashing
builder.Services.AddScoped<IPasswordHasher<User>, PasswordHasher<User>>();

// JWT configuration
var jwtKey = builder.Configuration["Jwt:Key"]
    ?? throw new InvalidOperationException("Missing Jwt:Key");

var jwtIssuer = builder.Configuration["Jwt:Issuer"]
    ?? throw new InvalidOperationException("Missing Jwt:Issuer");

var jwtAudience = builder.Configuration["Jwt:Audience"]
    ?? throw new InvalidOperationException("Missing Jwt:Audience");

var signingKey = new SymmetricSecurityKey(
    Convert.FromBase64String(jwtKey));

if (signingKey.KeySize < 256)
    throw new InvalidOperationException("JWT key must be at least 256 bits.");

builder.Services
    .AddAuthentication(JwtBearerDefaults.AuthenticationScheme)
    .AddJwtBearer(options =>
    {
        options.TokenValidationParameters = new TokenValidationParameters
        {
            ValidateIssuerSigningKey = true,
            IssuerSigningKey = signingKey,
            ValidateIssuer = true,
            ValidIssuer = jwtIssuer,
            ValidateAudience = true,
            ValidAudience = jwtAudience,
            ValidateLifetime = true,
            ClockSkew = TimeSpan.FromMinutes(1)
        };
    });

builder.Services.AddAuthorization();

var app = builder.Build();

app.UseAuthentication();
app.UseAuthorization();

// ================= AUTH APIs =================

// POST: Register
app.MapPost("/auth/register", async (
    RegisterRequest request,
    OrderDbContext db,
    IPasswordHasher<User> passwordHasher) =>
{
    if (string.IsNullOrWhiteSpace(request.Username) ||
        string.IsNullOrWhiteSpace(request.Email) ||
        string.IsNullOrWhiteSpace(request.Password))
    {
        return Results.BadRequest(new
        {
            message = "Username, email va password khong duoc de trong."
        });
    }

    var username = request.Username.Trim();
    var email = request.Email.Trim().ToLowerInvariant();

    if (username.Length < 3 || username.Length > 50)
        return Results.BadRequest(new
        {
            message = "Username phai co tu 3 den 50 ky tu."
        });

    if (request.Password.Length < 8)
        return Results.BadRequest(new
        {
            message = "Password phai co it nhat 8 ky tu."
        });

    try
    {
        _ = new MailAddress(email);
    }
    catch
    {
        return Results.BadRequest(new
        {
            message = "Email khong hop le."
        });
    }

    var normalizedUsername = username.ToLowerInvariant();

    var exists = await db.Users.AnyAsync(u =>
        u.Username.ToLower() == normalizedUsername ||
        u.Email.ToLower() == email);

    if (exists)
        return Results.Conflict(new
        {
            message = "Username hoac email da ton tai."
        });

    var user = new User
    {
        Username = username,
        Email = email,
        Role = "Customer"
    };

    user.PasswordHash = passwordHasher.HashPassword(
        user, request.Password);

    db.Users.Add(user);
    await db.SaveChangesAsync();

    return Results.Created($"/auth/users/{user.Id}", new
    {
        message = "Dang ky tai khoan thanh cong.",
        user.Id,
        user.Username,
        user.Email,
        user.Role,
        user.CreatedAt
    });
});

// POST: Login
app.MapPost("/auth/login", async (
    LoginRequest request,
    OrderDbContext db,
    IPasswordHasher<User> passwordHasher) =>
{
    if (string.IsNullOrWhiteSpace(request.UsernameOrEmail) ||
        string.IsNullOrWhiteSpace(request.Password))
    {
        return Results.BadRequest(new
        {
            message = "Vui long nhap tai khoan va mat khau."
        });
    }

    var login = request.UsernameOrEmail.Trim().ToLowerInvariant();

    var user = await db.Users.FirstOrDefaultAsync(u =>
        u.Username.ToLower() == login ||
        u.Email.ToLower() == login);

    if (user == null)
        return Results.Unauthorized();

    var verification = passwordHasher.VerifyHashedPassword(
        user, user.PasswordHash, request.Password);

    if (verification == PasswordVerificationResult.Failed)
        return Results.Unauthorized();

    if (verification == PasswordVerificationResult.SuccessRehashNeeded)
    {
        user.PasswordHash = passwordHasher.HashPassword(
            user, request.Password);

        await db.SaveChangesAsync();
    }

    var claims = new[]
    {
        new Claim(ClaimTypes.NameIdentifier, user.Id.ToString()),
        new Claim(ClaimTypes.Name, user.Username),
        new Claim(ClaimTypes.Email, user.Email),
        new Claim(ClaimTypes.Role, user.Role)
    };

    var credentials = new SigningCredentials(
        signingKey, SecurityAlgorithms.HmacSha256);

    var expiresAt = DateTime.UtcNow.AddHours(1);

    var token = new JwtSecurityToken(
        issuer: jwtIssuer,
        audience: jwtAudience,
        claims: claims,
        expires: expiresAt,
        signingCredentials: credentials);

    var accessToken = new JwtSecurityTokenHandler()
        .WriteToken(token);

    return Results.Ok(new
    {
        accessToken,
        tokenType = "Bearer",
        expiresAt,
        user = new
        {
            user.Id,
            user.Username,
            user.Email,
            user.Role
        }
    });
});

// ================= MENU =================

// GET: Menu (public)
var menuItems = new List<MenuItemDto>
{
    new(1, "Com ga", 45000),
    new(2, "Pho bo", 50000),
    new(3, "Bun cha", 40000),
    new(4, "Tra dao", 25000)
};

app.MapGet("/menu", () =>
{
    return Results.Ok(menuItems);
});

// ================= ORDER APIs =================

// POST: Create order
app.MapPost("/orders", async Task<IResult>
    (CreateOrderRequest request,
     OrderDbContext db,
     RabbitMqPublisher publisher,
     GrpcOrderClient grpcClient,
     CancellationToken cancellationToken) =>
{
    if (request.Items == null || request.Items.Count == 0)
    {
        return Results.BadRequest(new
        {
            message = "Don hang phai co it nhat mot mon."
        });
    }

    var orderItems = new List<OrderItem>();

    foreach (var item in request.Items)
    {
        if (item.Quantity <= 0)
        {
            return Results.BadRequest(new
            {
                message = "So luong phai lon hon 0."
            });
        }

        var menuItem = menuItems.FirstOrDefault(
            m => m.Id == item.MenuItemId);

        if (menuItem == null)
        {
            return Results.BadRequest(new
            {
                message = $"Khong tim thay mon co ID {item.MenuItemId}."
            });
        }

        orderItems.Add(new OrderItem
        {
            MenuItemId = menuItem.Id,
            Name = menuItem.Name,
            Price = menuItem.Price,
            Quantity = item.Quantity
        });
    }

    try
    {
        var grpcResult = await grpcClient.ValidateOrderAsync(
            request.Items.Select(item =>
                (item.MenuItemId, item.Quantity)),
            cancellationToken);

        if (!grpcResult.IsValid)
        {
            return Results.BadRequest(new
            {
                message = grpcResult.Message
            });
        }
    }
    catch (Grpc.Core.RpcException ex)
    {
        return Results.Problem(
            title: "Khong the ket noi GrpcOrderService",
            detail: ex.Status.Detail,
            statusCode: 503);
    }

    var order = new Order
    {
        CreatedAt = DateTime.UtcNow,
        Status = "Pending",
        Items = orderItems
    };

    order.Total = order.Items.Sum(
        item => item.Price * item.Quantity);

    db.Orders.Add(order);
    await db.SaveChangesAsync();

    await publisher.PublishOrderCreatedAsync(new
    {
        EventType = "OrderCreated",
        order.Id,
        order.CreatedAt,
        order.Status,
        order.Total,
        Items = order.Items.Select(item => new
        {
            item.MenuItemId,
            item.Name,
            item.Price,
            item.Quantity
        })
    });

    return Results.Accepted(
        $"/orders/{order.Id}",
        new
        {
            submissionId = order.Id,
            orderId = order.Id,
            order.CreatedAt,
            status = "Pending",
            statusUrl = $"/orders/{order.Id}",
            message = "Don hang da duoc tiep nhan va dang cho bep xu ly.",
            order.Total,
            Items = order.Items
        });
}).RequireAuthorization();

// GET: All orders
app.MapGet("/orders", async (OrderDbContext db) =>
{
    var orders = await db.Orders
        .Include(o => o.Items)
        .AsNoTracking()
        .OrderByDescending(o => o.CreatedAt)
        .ToListAsync();

    return Results.Ok(orders);
}).RequireAuthorization();

// GET: Order details
app.MapGet("/orders/{id:guid}", async Task<IResult>
    (Guid id, OrderDbContext db) =>
{
    var order = await db.Orders
        .Include(o => o.Items)
        .AsNoTracking()
        .FirstOrDefaultAsync(o => o.Id == id);

    if (order == null)
    {
        return Results.NotFound(new
        {
            message = "Khong tim thay don hang."
        });
    }

    return Results.Ok(order);
}).RequireAuthorization();

// PUT: Update order status (Admin only)
app.MapPut("/orders/{id:guid}/status", async (
    Guid id,
    string status,
    OrderDbContext db,
    RabbitMqPublisher publisher) =>
{
    var order = await db.Orders.FindAsync(id);

    if (order is null)
        return Results.NotFound(new { message = "Khong tim thay don hang." });

    var validStatuses = new[]
    {
        "Pending", "Preparing", "Ready", "Cancelled"
    };

    if (!validStatuses.Contains(status))
        return Results.BadRequest(new { message = "Trang thai khong hop le." });

    order.Status = status;
    await db.SaveChangesAsync();
    await publisher.PublishOrderStatusAsync(id, status);

    return Results.Ok(new
    {
        message = "Cap nhat trang thai thanh cong.",
        order.Id,
        order.Status
    });
}).RequireAuthorization(policy => policy.RequireRole("Admin"));

// DELETE: Delete order (Admin only)
app.MapDelete("/orders/{id:guid}", async (Guid id, OrderDbContext db) =>
{
    var order = await db.Orders
        .Include(o => o.Items)
        .FirstOrDefaultAsync(o => o.Id == id);

    if (order == null)
        return Results.NotFound(new
        {
            message = "Khong tim thay don hang."
        });

    db.Orders.Remove(order);
    await db.SaveChangesAsync();

    return Results.Ok(new
    {
        message = "Xoa don hang thanh cong.",
        order.Id
    });
}).RequireAuthorization(policy => policy.RequireRole("Admin"));

// Home
app.MapGet("/", () => Results.Ok(new
{
    message = "Restaurant Ordering System - OrderService",
    database = "PostgreSQL"
}));

app.Run();

// ================= REQUEST MODELS =================

public record RegisterRequest(
    string Username,
    string Email,
    string Password);

public record LoginRequest(
    string UsernameOrEmail,
    string Password);

public record MenuItemDto(int Id, string Name, decimal Price);

public record CreateOrderRequest(
    List<CreateOrderItemRequest>? Items);

public record CreateOrderItemRequest(
    int MenuItemId,
    int Quantity);
