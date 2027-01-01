{ lib }:
let
  legacyPolicy = builtins.fromTOML (builtins.readFile ../kitchen/agents.toml);
  adapters = [ "codex" "claude" "antigravity" "opencode" "gemini" "grok" ];

  defaultProxyHosts = {
    codex = [ "chatgpt.com" "auth.openai.com" ];
    claude = [ "api.anthropic.com" "platform.claude.com" ];
    antigravity = [
      "accounts.google.com"
      "oauth2.googleapis.com"
      "www.googleapis.com"
      "daily-cloudcode-pa.googleapis.com"
      "cloudcode-pa.googleapis.com"
      "aicode.googleapis.com"
    ];
    opencode = [ "openrouter.ai" ];
    gemini = [ "generativelanguage.googleapis.com" ];
    grok = [
      "auth.x.ai"
      "accounts.x.ai"
      "api.x.ai"
      "cli-chat-proxy.grok.com"
    ];
  };

  defaultCredentialFile = name: adapter:
    if adapter == "claude" then "claude-setup-token"
    else if adapter == "opencode" || adapter == "gemini" then "${name}-api-key"
    else null;

  cliFamily = {
    codex = "openai";
    claude = "anthropic";
    grok = "x-ai";
  };

  executableName = {
    codex = "codex";
    claude = "claude";
    antigravity = "agy";
    opencode = "opencode";
    gemini = "gemini";
    grok = "grok";
  };

  defaultLabel = name:
    if name == "codex" then "Kitchen Codex"
    else if name == "claude" then "Kitchen Claude"
    else if name == "grok" then "Kitchen Grok"
    else "Kitchen ${name}";

  effectiveProviders = config:
    let
      configured = config.services.order-up.providers;
      legacy = config.services.order-up-cook;
    in
    if configured != { } then configured
    else {
      codex = {
        adapter = "codex";
        package = legacy.codex;
        enable = builtins.elem "codex" legacy.enabledProviders;
        label = "Kitchen Codex";
        models = legacyPolicy.providers.codex.models;
        reviewModel = legacyPolicy.providers.codex.review_model;
        reconModel = null;
        advisorModel = null;
        review = null;
        recon = null;
        advisor = null;
        family = "openai";
        modelFamilies = { };
        catalog = false;
        dataTier = null;
        proxyHosts = defaultProxyHosts.codex;
        localProxyPort = null;
        credentialFile = null;
        opencodeProvider = "codex";
        opencodeProviderName = null;
        opencodePackage = null;
        opencodeBaseUrl = null;
        opencodeModels = { };
      };
      claude = {
        adapter = "claude";
        package = legacy.claude;
        enable = builtins.elem "claude" legacy.enabledProviders;
        label = "Kitchen Claude";
        models = legacyPolicy.providers.claude.models;
        reviewModel = legacyPolicy.providers.claude.review_model;
        reconModel = null;
        advisorModel = null;
        review = null;
        recon = null;
        advisor = null;
        family = "anthropic";
        modelFamilies = { };
        catalog = false;
        dataTier = null;
        proxyHosts = defaultProxyHosts.claude;
        localProxyPort = null;
        credentialFile = "claude-setup-token";
        opencodeProvider = "claude";
        opencodeProviderName = null;
        opencodePackage = null;
        opencodeBaseUrl = null;
        opencodeModels = { };
      };
    };

  effectiveOrder = config:
    let
      providers = effectiveProviders config;
      configured = config.services.order-up.defaults.coder;
    in
    if configured != [ ] then configured
    else if config.services.order-up.providers == { } then legacyPolicy.defaults.coder
    else builtins.attrNames providers;

  effectiveFloors = config:
    if config.services.order-up.floors != null then config.services.order-up.floors
    else legacyPolicy.floors;

  isLegacyOnly = config:
    let
      providers = effectiveProviders config;
      names = builtins.attrNames providers;
      orderUp = config.services.order-up;
      hasModelTierPolicies =
        orderUp.reconOrder != null
        || orderUp.advisorOrder != null
        || orderUp.reconPolicy != null
        || orderUp.advisorPolicy != null
        || orderUp.reviewFanout != null
        || lib.any (f: (f.preferredReviewers or [ ]) != [ ]) (effectiveFloors config);
      isLegacyEntry = name:
        builtins.elem name [ "codex" "claude" ]
        && providers.${name}.adapter == name
        && providers.${name}.family == cliFamily.${name}
        && providers.${name}.modelFamilies == { }
        && !providers.${name}.catalog
        && (providers.${name}.reconModel or null) == null
        && (providers.${name}.advisorModel or null) == null
        && (providers.${name}.review or null) == null
        && (providers.${name}.recon or null) == null
        && (providers.${name}.advisor or null) == null
        && (providers.${name}.dataTier or null) == null;
    in
    names != [ ] && !hasModelTierPolicies && lib.all isLegacyEntry names;

  allProxyHosts = providers:
    lib.unique (lib.concatLists (lib.mapAttrsToList (_: p: p.proxyHosts) providers));

  allLocalProxyPorts = providers:
    lib.unique (builtins.filter (port: port != null) (lib.mapAttrsToList (_: p: p.localProxyPort or null) providers));

  hasAdapter = adapter: providers:
    lib.any (p: p.adapter == adapter) (builtins.attrValues providers);

  providerNameRegex = "[a-z][a-z0-9-]{0,31}";
  familyRegex = "[a-z0-9][a-z0-9-]{0,39}";
  modelRegex = "[a-zA-Z0-9][][a-zA-Z0-9._:/-]{0,99}";
  hostRegex = "[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)+";
  fileRegex = "[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}";
in
{
  inherit
    legacyPolicy
    adapters
    defaultProxyHosts
    defaultCredentialFile
    cliFamily
    executableName
    defaultLabel
    effectiveProviders
    effectiveOrder
    effectiveFloors
    isLegacyOnly
    allProxyHosts
    allLocalProxyPorts
    hasAdapter
    providerNameRegex
    familyRegex
    modelRegex
    hostRegex
    fileRegex
    ;
}
