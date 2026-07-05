{ inputs, ... }:
{

  flake-file.inputs.crane.url = "github:ipetkov/crane";

  perSystem =
    { config, pkgs, ... }:
    let
      craneLib = inputs.crane.mkLib pkgs;
      commonArgs = {
        src = craneLib.cleanCargoSource inputs.self;
        strictDeps = true;
      };
      pad-sync = craneLib.buildPackage (
        commonArgs
        // {
          cargoArtifacts = craneLib.buildDepsOnly commonArgs;
          nativeBuildInputs = (commonArgs.nativeBuildInputs or [ ]) ++ [ pkgs.installShellFiles ];
          postInstall = ''
            installShellCompletion --cmd pad-sync --bash <($out/bin/pad-sync completions bash)
            installShellCompletion --cmd pad-sync --zsh <($out/bin/pad-sync completions zsh)
            installShellCompletion --cmd pad-sync --fish <($out/bin/pad-sync completions fish)
          '';
        }
      );
      checks = { inherit pad-sync; };
      packages.default = pad-sync;
      devShells.default = craneLib.devShell {
        inputsFrom = [
          pad-sync
          config.pre-commit.devShell
        ];
        packages = [
          pkgs.rust-analyzer
          pkgs.rustfmt
        ];
      };
    in
    {
      inherit checks devShells packages;
    };

}
