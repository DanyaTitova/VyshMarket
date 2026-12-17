FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src
COPY src/OrdersService/VyshMarket.OrdersService.csproj src/OrdersService/
RUN dotnet restore src/OrdersService/VyshMarket.OrdersService.csproj
COPY src/OrdersService/ src/OrdersService/
RUN dotnet publish src/OrdersService/VyshMarket.OrdersService.csproj -c Release -o /app/publish

FROM mcr.microsoft.com/dotnet/aspnet:8.0
WORKDIR /app
COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "VyshMarket.OrdersService.dll"]