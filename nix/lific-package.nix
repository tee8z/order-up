{ lib, stdenv, fetchurl, autoPatchelfHook }:

# Upstream Lific release binary (includes web UI and MCP client/server).
let
  artifacts = {
    x86_64-linux = {
      arch = "x86_64";
      sha256 = "87b20621ce7e075db1548200291372f6d2ca8255fe3d78a555a99b6c31180aed";
    };
    aarch64-linux = {
      arch = "aarch64";
      sha256 = "b79d946c353ca19fa49347da473d52234f0a19fa18973c0bda91af37f38aceda";
    };
  };
  artifact = artifacts.${stdenv.hostPlatform.system};
in
stdenv.mkDerivation rec {
  pname = "lific";
  version = "2.11.1";
  src = fetchurl {
    url = "https://github.com/VoidNullable/lific/releases/download/v${version}/lific-linux-${artifact.arch}";
    inherit (artifact) sha256;
  };
  dontUnpack = true;
  nativeBuildInputs = [ autoPatchelfHook ];
  installPhase = ''
    runHook preInstall
    install -Dm755 "$src" "$out/bin/lific"
    runHook postInstall
  '';
  meta = {
    description = "Self-hosted issue tracker with a web inbox and MCP server";
    homepage = "https://lific.dev";
    license = lib.licenses.asl20;
    platforms = builtins.attrNames artifacts;
    mainProgram = "lific";
    sourceProvenance = [ lib.sourceTypes.binaryNativeCode ];
  };
}
