{
  description = "Development shell for the zstar archive format and its SDKs";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs =
    { nixpkgs, ... }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      devShells = forAllSystems (
        pkgs:
        let
          python = pkgs.mkShell {
            packages = with pkgs; [
              just
              rustc
              cargo
              python315
              uv
              ruff
            ];
            RUST_BACKTRACE = "1";
            # Each uv interpreter needs its own sysconfig, especially free-threaded builds.
            shellHook = ''
              unset _PYTHON_SYSCONFIGDATA_NAME _PYTHON_HOST_PLATFORM
            '';
          };
          docs = pkgs.mkShellNoCC {
            packages = with pkgs; [
              just
              nodejs_26
              pnpm
            ];
          };
        in
        {
          inherit python docs;
          default = pkgs.mkShell {
            inputsFrom = [
              python
              docs
            ];
            packages = with pkgs; [
              rustfmt
              clippy
              go_1_27
              golangci-lint
              zstd
              actionlint
              shellcheck
              nixfmt
              deadnix
              statix
            ];
            RUST_BACKTRACE = "1";
          };
        }
      );
    };
}
