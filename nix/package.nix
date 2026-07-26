{
  lib,
  rustPlatform,
  protobuf,
}:

rustPlatform.buildRustPackage {
  pname = "ashi";
  version = "0.0.1";

  src = lib.cleanSource ../.;

  cargoLock.lockFile = ../Cargo.lock;
  nativeBuildInputs = [ protobuf ];

  cargoBuildFlags = [
    "-p"
    "ashi"
    "--bin"
    "ashi"
  ];
  cargoTestFlags = [
    "-p"
    "ashi"
  ];

  meta = {
    description = "Native Jujutsu repository server for Tangled";
    homepage = "https://github.com/garami-vcs/garami";
    license = with lib.licenses; [
      asl20
      mit
    ];
    mainProgram = "ashi";
    platforms = lib.platforms.linux;
  };
}
