using GrpcOrderService.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddGrpc();

var app = builder.Build();

app.MapGrpcService<OrderProcessorService>();

app.MapGet("/", () =>
    "GrpcOrderService is running.");

app.Run();