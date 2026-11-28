{
  description = "Lightweight Prometheus exporter for go2rtc";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = import nixpkgs { inherit system; };
        go2rtc-exporter = pkgs.buildGoModule {
          pname = "go2rtc-exporter";
          version = "0.1.0";
          src = ./.;
          subPackages = [ "cmd/go2rtc-exporter" ];
          vendorHash = "sha256-TcxwOk1ogxG207n9AdM2r49U7Ipd9o5zJIy1s/5V0QM=";

          meta = with pkgs.lib; {
            description = "Lightweight Prometheus exporter for go2rtc";
            license = licenses.mit;
            mainProgram = "go2rtc-exporter";
          };
        };
      in
      {
        packages = {
          inherit go2rtc-exporter;
          default = go2rtc-exporter;
        };

        devShells.default = pkgs.mkShell {
          packages = with pkgs; [
            go
            gopls
            gotools
            golangci-lint
          ];

          shellHook = ''
            echo "go2rtc-exporter development shell"
            echo "Go $(go version)"
          '';
        };
      }) // {
        nixosModules.default = { config, lib, pkgs, ... }:
          let
            cfg = config.services.go2rtc-exporter;
            port = lib.toInt (lib.last (lib.splitString ":" cfg.listenAddress));
          in
          {
            options.services.go2rtc-exporter = {
              enable = lib.mkEnableOption "go2rtc Prometheus exporter";

              package = lib.mkPackageOption self.packages.${pkgs.stdenv.hostPlatform.system} "go2rtc-exporter" { };

              go2rtcUrl = lib.mkOption {
                type = lib.types.str;
                default = "http://127.0.0.1:1984";
                description = "URL to the go2rtc instance.";
              };

              listenAddress = lib.mkOption {
                type = lib.types.str;
                default = ":9840";
                description = "Address to listen on for metrics.";
              };

              timeout = lib.mkOption {
                type = lib.types.str;
                default = "5s";
                description = "HTTP request timeout for scraping go2rtc.";
              };

              openFirewall = lib.mkOption {
                type = lib.types.bool;
                default = false;
                description = "Whether to open the metrics port in the firewall.";
              };
            };

            config = lib.mkIf cfg.enable {
              systemd.services.go2rtc-exporter = {
                description = "Prometheus exporter for go2rtc";
                after = [ "network.target" "go2rtc.service" ];
                wantedBy = [ "multi-user.target" ];

                serviceConfig = {
                  ExecStart = "${lib.getExe cfg.package} --go2rtc.url=${cfg.go2rtcUrl} --web.listen-address=${cfg.listenAddress} --go2rtc.timeout=${cfg.timeout}";
                  Restart = "on-failure";
                  RestartSec = "5s";

                  DynamicUser = true;
                  ProtectSystem = "strict";
                  ProtectHome = true;
                  NoNewPrivileges = true;
                  PrivateTmp = true;
                  ProtectKernelTunables = true;
                  ProtectKernelModules = true;
                  ProtectControlGroups = true;
                  RestrictAddressFamilies = [ "AF_INET" "AF_INET6" "AF_UNIX" ];
                  CapabilityBoundingSet = "";
                };
              };

              networking.firewall.allowedTCPPorts = lib.mkIf cfg.openFirewall [ port ];
            };
          };
      };
}
