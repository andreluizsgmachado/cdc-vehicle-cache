# Build context: repository root (docker build -f src/VehicleCache.MockWriters/Dockerfile .)
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /repo
COPY global.json Directory.Build.props Directory.Packages.props ./
COPY src/VehicleCache.Scenario/VehicleCache.Scenario.csproj src/VehicleCache.Scenario/
COPY src/VehicleCache.MockWriters/VehicleCache.MockWriters.csproj src/VehicleCache.MockWriters/
RUN dotnet restore src/VehicleCache.MockWriters/VehicleCache.MockWriters.csproj
COPY src/ src/
RUN dotnet publish src/VehicleCache.MockWriters/VehicleCache.MockWriters.csproj -c Release -o /out --no-restore

FROM mcr.microsoft.com/dotnet/runtime:10.0
WORKDIR /app
COPY --from=build /out .
USER $APP_UID
ENTRYPOINT ["dotnet", "VehicleCache.MockWriters.dll"]
