{
  description = "dagweave connector: in-cluster Argo Workflows operator (dev shell)";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = { self, nixpkgs }:
    let
      # The host architectures the dev shell supports.
      systems = [ "x86_64-linux" "aarch64-linux" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in {
      devShells = forAllSystems (pkgs:
        let
          # envtest control-plane binaries (kube-apiserver, etcd, kubectl) as native
          # NixOS derivations. controller-runtime's envtest runs these as local
          # loopback processes, sidestepping the docker-published-port TLS reset that
          # blocks host->k3d/kind apiserver access in constrained environments.
          envtestAssets = pkgs.symlinkJoin {
            name = "kubebuilder-envtest-assets";
            paths = [ pkgs.kubernetes pkgs.etcd ];
          };
        in {
          default = pkgs.mkShell {
            packages = [
              # Go toolchain (go.mod's go directive is on the 1.26 line)
              pkgs.go
              pkgs.gopls
              pkgs.gotools

              # Operator scaffolding + codegen
              pkgs.kubebuilder
              pkgs.kustomize

              # Linting
              pkgs.golangci-lint

              # Protobuf / Connect contract toolchain
              pkgs.buf
              pkgs.protobuf
              pkgs.protoc-gen-go
              pkgs.protoc-gen-connect-go

              # Local Kubernetes for integration/e2e tests
              pkgs.k3d
              pkgs.kubectl
              pkgs.kubernetes-helm
              pkgs.docker-client

              pkgs.git
              pkgs.gnumake
            ];

            # controller-gen and setup-envtest are go-installed into ./bin by the
            # Makefile; envtest's downloaded apiserver/etcd binaries do not run on
            # NixOS, so integration tests target a real k3d cluster instead.
            shellHook = ''
              export GOTOOLCHAIN=local
              # Point envtest at the native NixOS control-plane binaries so `make test`
              # works without setup-envtest's downloaded (non-NixOS) binaries.
              export KUBEBUILDER_ASSETS="${envtestAssets}/bin"
            '';
          };
        });
    };
}
