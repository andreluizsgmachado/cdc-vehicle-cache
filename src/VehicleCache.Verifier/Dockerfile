# Build context: repository root (docker build -f src/VehicleCache.Verifier/Dockerfile .)
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /repo
COPY global.json Directory.Build.props Directory.Packages.props ./
COPY src/VehicleCache.Core/VehicleCache.Core.csproj src/VehicleCache.Core/
COPY src/VehicleCache.Scenario/VehicleCache.Scenario.csproj src/VehicleCache.Scenario/
COPY src/VehicleCache.Verifier/VehicleCache.Verifier.csproj src/VehicleCache.Verifier/
RUN dotnet restore src/VehicleCache.Verifier/VehicleCache.Verifier.csproj
COPY src/ src/
RUN dotnet publish src/VehicleCache.Verifier/VehicleCache.Verifier.csproj -c Release -o /out --no-restore

FROM mcr.microsoft.com/dotnet/runtime:10.0
WORKDIR /app
COPY --from=build /out .
USER $APP_UID
ENTRYPOINT ["dotnet", "VehicleCache.Verifier.dll"]
