{
  description = "Asyncio Server-Sent Events client on aiohttp, with a Cython parser";

  inputs = {
    nixpkgs.url = "https://flakehub.com/f/NixOS/nixpkgs/0";
    pyproject-nix = {
      url = "github:pyproject-nix/pyproject.nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    uv2nix = {
      url = "github:pyproject-nix/uv2nix";
      inputs.pyproject-nix.follows = "pyproject-nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    pyproject-build-systems = {
      url = "github:pyproject-nix/build-system-pkgs";
      inputs.pyproject-nix.follows = "pyproject-nix";
      inputs.uv2nix.follows = "uv2nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    {
      self,
      nixpkgs,
      pyproject-nix,
      uv2nix,
      pyproject-build-systems,
      ...
    }:
    let
      inherit (nixpkgs) lib;

      supportedSystems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];

      forEachSupportedSystem =
        f:
        lib.genAttrs supportedSystems (
          system:
          f {
            inherit system;
            pkgs = nixpkgs.legacyPackages.${system};
          }
        );

      # The Python for the build, tests and dev shell is the one in .python-version,
      # as for uv. Only the minor version counts, since nixpkgs has one release of
      # each: "3.12" or "3.12.7" selects python312. requires-python in pyproject.toml
      # must allow it.
      pythonVersion = lib.versions.majorMinor (lib.fileContents ./.python-version);
      pythonFor =
        pkgs:
        pkgs."python${lib.replaceStrings [ "." ] [ "" ] pythonVersion}"
          or (throw ".python-version asks for Python ${pythonVersion}, which nixpkgs doesn't have");

      workspace = uv2nix.lib.workspace.loadWorkspace { workspaceRoot = ./.; };
      overlay = workspace.mkPyprojectOverlay { sourcePreference = "wheel"; };

      pythonSets = forEachSupportedSystem (
        { pkgs, ... }:
        (pkgs.callPackage pyproject-nix.build.packages { python = pythonFor pkgs; }).overrideScope (
          lib.composeManyExtensions [
            pyproject-build-systems.overlays.wheel
            overlay
            # Build the library from the files its build reads, so that a change
            # to the tests or this flake does not compile the parser again
            (_final: prev: {
              aiosse = prev.aiosse.overrideAttrs (_old: {
                src = lib.fileset.toSource {
                  root = ./.;
                  fileset = lib.fileset.unions [
                    ./pyproject.toml
                    ./setup.py
                    ./MANIFEST.in
                    ./README.md
                    ./LICENSE
                    ./src
                  ];
                };
              });
            })
          ]
        )
      );

      # Runtime deps only
      libEnvs = forEachSupportedSystem (
        { system, ... }: pythonSets.${system}.mkVirtualEnv "aiosse-env" workspace.deps.default
      );

      # Includes the dev group (pytest, pytest-xdist, ruff, basedpyright)
      # at the versions in uv.lock
      testEnvs = forEachSupportedSystem (
        { system, ... }:
        pythonSets.${system}.mkVirtualEnv "aiosse-test-env" (
          workspace.deps.default // { aiosse = [ "dev" ]; }
        )
      );
    in
    {
      packages = forEachSupportedSystem (
        { system, ... }:
        let
          pythonSet = pythonSets.${system};
        in
        {
          # Python with the library installed
          default = libEnvs.${system};

          # The sdist. There is no wheel here: the parser is compiled, and a wheel
          # built by Nix is linked against the Nix store, so it only runs on a
          # machine that has those paths (pyproject.nix refuses to build one for
          # distribution). CI builds the wheels it publishes with cibuildwheel:
          # see .github/workflows/build.yml.
          dist =
            (pythonSet.aiosse.override { pyprojectHook = pythonSet.pyprojectDistHook; }).overrideAttrs
              (old: {
                env = (old.env or { }) // {
                  uvBuildType = "sdist";
                };
              });
        }
      );

      checks = forEachSupportedSystem (
        { pkgs, system }:
        {
          # Every test runs against fakes, so the whole suite fits the sandbox. The
          # scenario tests serve on loopback, which the macOS sandbox must be told
          # to allow. Coverage is of the Python modules; the compiled parser is
          # tested, not measured.
          pytest =
            pkgs.runCommand "aiosse-pytest"
              {
                nativeBuildInputs = [ testEnvs.${system} ];
                __darwinAllowLocalNetworking = true;
              }
              ''
                cp -r ${./.} src && chmod -R +w src && cd src
                pytest -p no:cacheprovider --cov --cov-fail-under=100
                touch $out
              '';
          ruff = pkgs.runCommand "aiosse-ruff" { nativeBuildInputs = [ testEnvs.${system} ]; } ''
            cd ${./.}
            ruff check --no-cache .
            ruff format --check --no-cache .
            touch $out
          '';
          # The parser is a compiled module with a stub, and a stub without its
          # module is an error: the build goes next to the stub, where `uv sync`
          # puts it in a checkout
          basedpyright =
            pkgs.runCommand "aiosse-basedpyright" { nativeBuildInputs = [ testEnvs.${system} ]; }
              ''
                cp -r ${./.} src && chmod -R +w src && cd src
                ln -s ${testEnvs.${system}}/lib/python*/site-packages/aiosse/*.so src/aiosse/
                basedpyright --pythonpath ${testEnvs.${system}}/bin/python
                touch $out
              '';
        }
      );

      formatter = forEachSupportedSystem (
        { pkgs, system }:
        pkgs.writeShellApplication {
          name = "fmt";
          runtimeInputs = [
            # Just the locked ruff, so formatting never waits on a build of the library
            (pythonSets.${system}.mkVirtualEnv "aiosse-fmt-env" { ruff = [ ]; })
            pkgs.nixfmt
            pkgs.findutils
          ];
          text = ''
            # Python: apply ruff's safe fixes, import sorting among them, then format.
            # Whatever is left to fix by hand fails `nix flake check`.
            ruff check --fix --exit-zero --silent .
            ruff format .
            # Formatting can split a call over lines with no trailing comma, which
            # COM812 (in lint.select = ["ALL"]) then adds; formatting again puts
            # one argument on each line, where both agree.
            ruff check --fix --exit-zero --silent .
            ruff format --quiet .

            # Nix
            find . -name '*.nix' -not -path './.venv/*' -exec nixfmt {} +
          '';
        }
      );

      devShells = forEachSupportedSystem (
        { pkgs, system }:
        let
          python = pythonFor pkgs;
        in
        {
          # ruff and basedpyright come from the venv via `uv run`, at the locked versions.
          # mkShell, not mkShellNoCC: `uv sync` compiles the Cython parser.
          default = pkgs.mkShell {
            packages = [
              self.formatter.${system}
              pkgs.uv
              python
              pkgs.nixfmt
            ]
            ++ lib.optionals pkgs.stdenv.isLinux [ pkgs.glibcLocales ];

            env = {
              UV_PYTHON = lib.getExe python;
              UV_PYTHON_DOWNLOADS = "never";
            };

            shellHook = ''
              # Keep Nix-provided Python packages from leaking into the venv
              unset PYTHONPATH

              if [ ! -d '.venv' ]; then
                uv sync
              fi

              # Commit through the repo's hooks: nix fmt, the quick checks, the tests
              if [ -d '.githooks' ] && [ "$(git config core.hooksPath)" != '.githooks' ]; then
                git config core.hooksPath .githooks
              fi

              export CUSTOM_PS1="(flake) $PS1"
              echo "Project using $(python --version) and $(nix --version)"
            ''
            + lib.optionalString pkgs.stdenv.isLinux ''
              export LOCALE_ARCHIVE=${pkgs.glibcLocales}/lib/locale/locale-archive
            '';
          };
        }
      );
    };
}
