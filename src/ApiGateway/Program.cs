using Yarp.ReverseProxy.Configuration;

var builder = WebApplication.CreateBuilder(args);

var ordersTarget = builder.Configuration["ReverseProxy:Clusters:ordersCluster:Destinations:d1:Address"] ?? "http://localhost:5001";
var paymentsTarget = builder.Configuration["ReverseProxy:Clusters:paymentsCluster:Destinations:d1:Address"] ?? "http://localhost:5002";

RouteConfig[] routes =
[
    new() { RouteId = "orders", ClusterId = "ordersCluster", Match = new() { Path = "/api/orders/{**catch-all}" } },
    new() { RouteId = "payments", ClusterId = "paymentsCluster", Match = new() { Path = "/api/payments/{**catch-all}" } }
];

ClusterConfig[] clusters =
[
    new() { ClusterId = "ordersCluster", Destinations = new Dictionary<string, DestinationConfig> { ["d1"] = new() { Address = ordersTarget } } },
    new() { ClusterId = "paymentsCluster", Destinations = new Dictionary<string, DestinationConfig> { ["d1"] = new() { Address = paymentsTarget } } }
];

builder.Services.AddReverseProxy().LoadFromMemory(routes, clusters);
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

var app = builder.Build();
app.UseSwagger();
app.UseSwaggerUI();
app.MapReverseProxy();
app.Run();