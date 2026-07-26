{
  config,
  lib,
  pkgs,
  ...
}:

let
  cfg = config.services.ashi;
in
{
  options.services.ashi = {
    enable = lib.mkEnableOption "Ashi native Jujutsu repository hosting";

    package = lib.mkOption {
      type = lib.types.package;
      default = pkgs.callPackage ./package.nix { };
      defaultText = lib.literalExpression "pkgs.callPackage ./package.nix { }";
      description = "Ashi package to run.";
    };

    user = lib.mkOption {
      type = lib.types.str;
      default = "ashi";
      description = "System user that owns hosted repository data.";
    };

    group = lib.mkOption {
      type = lib.types.str;
      default = "ashi";
      description = ''
        Group allowed to access Ashi's administration socket. Add the Tangled Knot service user to
        this group.
      '';
    };

    dataListen = lib.mkOption {
      type = lib.types.str;
      default = "127.0.0.1:50051";
      description = "Loopback gRPC listener reached through the TLS reverse proxy.";
    };

    knotAuthorizationUrl = lib.mkOption {
      type = lib.types.str;
      default = "http://127.0.0.1:5444/ashi/authorize";
      description = "Explicit loopback Knot service-auth authorization endpoint.";
    };

    serviceDid = lib.mkOption {
      type = lib.types.strMatching "^did:[^#[:space:]]+$";
      example = "did:web:knot.example";
      description = "Knot service DID advertised as the service-auth JWT audience.";
    };

    maximumObjectBytes = lib.mkOption {
      type = lib.types.ints.positive;
      default = 4 * 1024 * 1024 * 1024;
      description = "Maximum accepted size of one native object.";
    };

    maximumRequestBytes = lib.mkOption {
      type = lib.types.ints.positive;
      default = 8 * 1024 * 1024 * 1024;
      description = "Maximum aggregate object bytes accepted by one push.";
    };

    maximumConcurrentStreams = lib.mkOption {
      type = lib.types.ints.positive;
      default = 32;
      description = "Maximum concurrent Fetch and Push streams.";
    };

    drainTimeoutSeconds = lib.mkOption {
      type = lib.types.ints.positive;
      default = 30;
      description = "Grace period for in-flight requests during shutdown.";
    };

    gcGraceSeconds = lib.mkOption {
      type = lib.types.ints.unsigned;
      default = 24 * 60 * 60;
      description = "Minimum age of an unreachable object before garbage collection.";
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion = cfg.maximumRequestBytes >= cfg.maximumObjectBytes;
        message = "services.ashi.maximumRequestBytes must be at least maximumObjectBytes";
      }
    ];

    users.groups.${cfg.group} = { };
    users.users.${cfg.user} = {
      isSystemUser = true;
      group = cfg.group;
      description = "Ashi repository service";
    };

    systemd.services.ashi = {
      description = "Ashi native Jujutsu repository server";
      wantedBy = [ "multi-user.target" ];
      after = [ "network.target" ];

      environment = {
        ASHI_DATA_LISTEN = cfg.dataListen;
        ASHI_ADMIN_SOCKET = "/run/ashi/admin.sock";
        ASHI_REPOSITORY_ROOT = "/var/lib/ashi/repositories";
        ASHI_KNOT_AUTHORIZATION_URL = cfg.knotAuthorizationUrl;
        ASHI_SERVICE_DID = cfg.serviceDid;
        ASHI_MAXIMUM_OBJECT_BYTES = toString cfg.maximumObjectBytes;
        ASHI_MAXIMUM_REQUEST_BYTES = toString cfg.maximumRequestBytes;
        ASHI_MAXIMUM_CONCURRENT_STREAMS = toString cfg.maximumConcurrentStreams;
        ASHI_DRAIN_TIMEOUT_SECONDS = toString cfg.drainTimeoutSeconds;
        ASHI_GC_GRACE_SECONDS = toString cfg.gcGraceSeconds;
      };

      serviceConfig = {
        Type = "simple";
        User = cfg.user;
        Group = cfg.group;
        ExecStart = "${lib.getExe cfg.package} serve";
        Restart = "on-failure";
        RestartSec = "5s";
        TimeoutStopSec = "${toString (cfg.drainTimeoutSeconds + 5)}s";

        StateDirectory = "ashi";
        StateDirectoryMode = "0750";
        RuntimeDirectory = "ashi";
        RuntimeDirectoryMode = "0750";
        UMask = "0007";

        CapabilityBoundingSet = "";
        DevicePolicy = "closed";
        LockPersonality = true;
        MemoryDenyWriteExecute = true;
        NoNewPrivileges = true;
        PrivateDevices = true;
        PrivateMounts = true;
        PrivateTmp = true;
        ProcSubset = "pid";
        ProtectClock = true;
        ProtectControlGroups = true;
        ProtectHome = true;
        ProtectHostname = true;
        ProtectKernelLogs = true;
        ProtectKernelModules = true;
        ProtectKernelTunables = true;
        ProtectProc = "invisible";
        ProtectSystem = "strict";
        RemoveIPC = true;
        RestrictAddressFamilies = [
          "AF_INET"
          "AF_INET6"
          "AF_UNIX"
        ];
        RestrictNamespaces = true;
        RestrictRealtime = true;
        RestrictSUIDSGID = true;
        SystemCallArchitectures = "native";
        SystemCallFilter = [
          "@system-service"
          "~@privileged"
          "~@resources"
        ];
        IPAddressDeny = "any";
        IPAddressAllow = "localhost";
      };
    };
  };
}
