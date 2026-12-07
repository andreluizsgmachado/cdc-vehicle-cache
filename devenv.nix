{ pkgs, ... }:

# Pinned toolchain for the whole project (versions locked by devenv.lock).
# Container runtime is not managed here: Docker must be available (Docker Desktop WSL integration or Docker Engine).
{
  packages = [
    pkgs.just      # task runner: `just up`, `just e2e`
    pkgs.kubectl
    pkgs.kind      # local Kubernetes cluster in Docker
    pkgs.devspace  # builds images and deploys the manifests into the cluster
    pkgs.jq
  ];

  languages.dotnet = {
    enable = true;
    package = pkgs.dotnetCorePackages.sdk_10_0;
  };

  env.DOTNET_CLI_TELEMETRY_OPTOUT = "1";
  env.DOTNET_NOLOGO = "1";

  enterShell = ''
    echo "cdc-vehicle-cache dev shell — run: just up | just e2e"
  '';
}
