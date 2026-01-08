# Build stage
FROM mcr.microsoft.com/dotnet/sdk:9.0 AS build
WORKDIR /src

# Copy solution and project files
COPY ["KafkaStreamsMicroservices.sln", "."]
COPY ["src/Shared/Shared.csproj", "src/Shared/"]
COPY ["src/Payment.API/Payment.API.csproj", "src/Payment.API/"]

# Restore dependencies
RUN dotnet restore "src/Payment.API/Payment.API.csproj"

# Copy source code
COPY ["src/Shared/", "src/Shared/"]
COPY ["src/Payment.API/", "src/Payment.API/"]

# Build and publish
WORKDIR "/src/src/Payment.API"
RUN dotnet build "Payment.API.csproj" -c Release -o /app/build
RUN dotnet publish "Payment.API.csproj" -c Release -o /app/publish /p:UseAppHost=false

# Runtime stage
FROM mcr.microsoft.com/dotnet/aspnet:9.0 AS final
WORKDIR /app
COPY --from=build /app/publish .
EXPOSE 8080
ENTRYPOINT ["dotnet", "Payment.API.dll"]
