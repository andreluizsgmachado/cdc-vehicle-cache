# Build context: repository root (docker build -f src/VehicleCache.Worker/Dockerfile .)
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /repo
COPY global.json Directory.Build.props Directory.Packages.props ./
COPY src/VehicleCache.Core/VehicleCache.Core.csproj src/VehicleCache.Core/
COPY src/VehicleCache.Worker/VehicleCache.Worker.csproj src/VehicleCache.Worker/
RUN dotnet restore src/VehicleCache.Worker/VehicleCache.Worker.csproj
COPY src/ src/
RUN dotnet publish src/VehicleCache.Worker/VehicleCache.Worker.csproj -c Release -o /out --no-restore

FROM mcr.microsoft.com/dotnet/runtime:10.0
WORKDIR /app
COPY --from=build /out .
USER $APP_UID
ENTRYPOINT ["dotnet", "VehicleCache.Worker.dll"]
