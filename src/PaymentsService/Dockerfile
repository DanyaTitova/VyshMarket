FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src
COPY src/PaymentsService/VyshMarket.PaymentsService.csproj src/PaymentsService/
RUN dotnet restore src/PaymentsService/VyshMarket.PaymentsService.csproj
COPY src/PaymentsService/ src/PaymentsService/
RUN dotnet publish src/PaymentsService/VyshMarket.PaymentsService.csproj -c Release -o /app/publish

FROM mcr.microsoft.com/dotnet/aspnet:8.0
WORKDIR /app
COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "VyshMarket.PaymentsService.dll"]