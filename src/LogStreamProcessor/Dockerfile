# Build stage
FROM mcr.microsoft.com/dotnet/sdk:9.0 AS build
WORKDIR /src

# Copy solution and project files
COPY ["KafkaStreamsMicroservices.sln", "."]
COPY ["src/Shared/Shared.csproj", "src/Shared/"]
COPY ["src/StreamProcessor/StreamProcessor.csproj", "src/StreamProcessor/"]

# Restore dependencies
RUN dotnet restore "src/StreamProcessor/StreamProcessor.csproj"

# Copy source code
COPY ["src/Shared/", "src/Shared/"]
COPY ["src/StreamProcessor/", "src/StreamProcessor/"]

# Build and publish
WORKDIR "/src/src/StreamProcessor"
RUN dotnet build "StreamProcessor.csproj" -c Release -o /app/build
RUN dotnet publish "StreamProcessor.csproj" -c Release -o /app/publish /p:UseAppHost=false

# Runtime stage
FROM mcr.microsoft.com/dotnet/aspnet:9.0 AS final
WORKDIR /app
COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "StreamProcessor.dll"]
