{
  description = "Development shell for the zstar archive format and its SDKs";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = { nixpkgs, ... }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [
            rustc
            cargo
            rustfmt
            clippy
            go_1_27
            python3
            uv
            nodejs_24
            pnpm
            just
            ruff
            golangci-lint
          ];
          RUST_BACKTRACE = "1";
        };
      });
    };
}
