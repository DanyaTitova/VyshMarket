FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src
COPY src/ApiGateway/VyshMarket.ApiGateway.csproj src/ApiGateway/
RUN dotnet restore src/ApiGateway/VyshMarket.ApiGateway.csproj
COPY src/ApiGateway/ src/ApiGateway/
RUN dotnet publish src/ApiGateway/VyshMarket.ApiGateway.csproj -c Release -o /app/publish

FROM mcr.microsoft.com/dotnet/aspnet:8.0
WORKDIR /app
COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "VyshMarket.ApiGateway.dll"]