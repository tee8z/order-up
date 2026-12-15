{ pkgs, source }:
let
  inherit (pkgs) lib;
  fontConfig = pkgs.makeFontsConf {
    fontDirectories = [ pkgs.dejavu_fonts ];
    impureFontDirectories = [ ];
    includes = [ ];
  };
  browsers = pkgs.playwright-driver.selectBrowsers {
    withChromium = false;
    withFirefox = false;
    withWebkit = false;
    withFfmpeg = false;
  };
  isolation = ''
    --unshare-all --die-with-parent --new-session --cap-drop ALL \
      --ro-bind /nix/store /nix/store --proc /proc --dev /dev --tmpfs /tmp \
      --dir /home --dir /etc --symlink ${pkgs.runtimeShell} /bin/sh --clearenv \
      --setenv HOME /tmp --setenv TMPDIR /tmp --setenv LANG C.UTF-8 \
      --setenv PATH ${lib.makeBinPath [ pkgs.bash pkgs.coreutils pkgs.python3 ]}'';
  start = pkgs.writeShellScript "order-up-start-review-app" ''
    set -eu
    port="$1"
    shift
    exec ${pkgs.bubblewrap}/bin/bwrap ${isolation} --share-net \
      --ro-bind /app /app --chdir /app --setenv HOST 127.0.0.1 --setenv PORT "$port" -- "$@"
  '';
in pkgs.writeShellScript "order-up-evaluate-browser" ''
  set -eu
  work="$1"
  shift
  exec ${pkgs.bubblewrap}/bin/bwrap ${isolation} \
    --ro-bind "$work" /app --chdir /app \
    --ro-bind ${fontConfig} /etc/fonts/fonts.conf --setenv FONTCONFIG_FILE /etc/fonts/fonts.conf \
    --setenv ORDER_UP_BROWSER_APP ${start} \
    --setenv ORDER_UP_PLAYWRIGHT_CORE ${pkgs.playwright-driver} \
    --setenv PLAYWRIGHT_BROWSERS_PATH ${browsers} \
    -- ${pkgs.nodejs}/bin/node ${source}/browser-driver.cjs "$@"
''
