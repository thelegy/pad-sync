{
  inputs = {
    quasar.url = "github:queezle42/quasar/observable-set";
    nixpkgs.follows = "quasar/nixpkgs";
  };

  outputs = { self, nixpkgs, quasar }:
  with nixpkgs.lib;
  let
    systems = platforms.unix;
    forAllSystems = genAttrs systems;
    getHaskellPackages = pkgs: pattern: pipe pkgs.haskell.packages [
      attrNames
      (filter (x: !isNull (strings.match pattern x)))
      (sort (x: y: x>y))
      (map (x: pkgs.haskell.packages.${x}))
      head
    ];
  in {
    packages = forAllSystems (system:
      let
        pkgs = import nixpkgs { inherit system; overlays = [ quasar.overlays.default self.overlays.default ]; };
        haskellPackages = getHaskellPackages pkgs "ghc96.";
      in rec {
        pad-sync = haskellPackages.pad-sync;
        default = pad-sync;
      }
    );

    overlays.default = final: prev: {
      haskell = prev.haskell // {
        packageOverrides = hfinal: hprev: prev.haskell.packageOverrides hfinal hprev // {
          pad-sync = hfinal.callCabal2nix "pad-sync" ./. {};
        };
      };
    };

    checks = mapAttrs (_k: filterAttrs (k: _v: k != "default")) self.packages;

    devShells = forAllSystems (system:
      let
        pkgs = import nixpkgs { inherit system; overlays = [
          quasar.overlays.default
          self.overlays.default
        ]; };
        haskellPackages = getHaskellPackages pkgs "ghc96.";
      in rec {
        default = haskellPackages.shellFor {
          packages = hpkgs: [
            hpkgs.pad-sync
          ];
          nativeBuildInputs = [
            pkgs.cabal-install
            pkgs.zsh
            pkgs.entr
            pkgs.ghcid
            haskellPackages.haskell-language-server
            pkgs.hlint
          ];
        };
      }
    );
  };
}
