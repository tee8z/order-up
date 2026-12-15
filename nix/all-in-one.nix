{ lib, ... }:
# Turnkey single-host order up stack: enables order up, managed Paseo daemon,
# local Lific issue tracker/inbox, unified web UI/API (`order-up-server`), and
# builder board (`order-up-board`) with one import.
# Set `services.order-up.user = "<your-user>"` and optionally override
# `services.order-up.lific.mode = "remote"; services.order-up.lific.url = "https://...";`.
{
  imports = [ ./order-up.nix ];

  services.order-up = {
    enable = lib.mkDefault true;
    paseo.manage = lib.mkDefault true;
    lific.mode = lib.mkDefault "local";
    server = {
      enable = lib.mkDefault true;
      readWrite = lib.mkDefault true;
    };
    board.enable = lib.mkDefault true;
  };
}
