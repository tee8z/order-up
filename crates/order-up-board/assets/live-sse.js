/* order up real-time SSE updater for standalone builder board (strict CSP: script-src 'self'). */
(function () {
  "use strict";
  if (typeof window === "undefined" || typeof window.EventSource !== "function") return;

  function findRoot() {
    return document.querySelector("[data-sse-url]");
  }

  function setStatus(state, label) {
    document.documentElement.dataset.sse = state;
    var nodes = document.querySelectorAll(".sse-status");
    for (var i = 0; i < nodes.length; i++) {
      nodes[i].textContent = label;
    }
  }

  function detailKey(el, idx) {
    var sum = el.querySelector("summary");
    return (sum ? sum.textContent.trim() : "") + "#" + idx;
  }

  function captureOpenDetails(root) {
    var open = new Set();
    var all = root.querySelectorAll("details");
    for (var i = 0; i < all.length; i++) {
      if (all[i].open) open.add(detailKey(all[i], i));
    }
    return open;
  }

  function restoreOpenDetails(root, open) {
    if (!open || open.size === 0) return;
    var all = root.querySelectorAll("details");
    for (var i = 0; i < all.length; i++) {
      if (open.has(detailKey(all[i], i))) all[i].open = true;
    }
  }

  var SCROLL_SELECTOR = ".flow-graph-scroll";

  function captureScroll(root) {
    var saved = [];
    var els = root.querySelectorAll(SCROLL_SELECTOR);
    for (var i = 0; i < els.length; i++) {
      if (els[i].scrollLeft > 0 || els[i].scrollTop > 0) {
        saved.push({ idx: i, left: els[i].scrollLeft, top: els[i].scrollTop });
      }
    }
    return saved;
  }

  function restoreScroll(root, saved) {
    if (!saved || saved.length === 0) return;
    var els = root.querySelectorAll(SCROLL_SELECTOR);
    for (var i = 0; i < saved.length; i++) {
      var el = els[saved[i].idx];
      if (el) {
        el.scrollLeft = saved[i].left;
        el.scrollTop = saved[i].top;
      }
    }
  }

  function captureFocusTarget(root) {
    var active = document.activeElement;
    if (!active || !root.contains(active)) return null;
    if (active.id) return { by: "id", value: active.id };
    var tag = active.tagName;
    if (tag === "A" && active.getAttribute("href")) {
      return { by: "href", value: active.getAttribute("href"), text: active.textContent.trim() };
    }
    if (tag === "SUMMARY") {
      var details = active.closest("details");
      if (details) {
        var allDetails = Array.from(root.querySelectorAll("details"));
        var idx = allDetails.indexOf(details);
        if (idx >= 0) return { by: "detail", value: detailKey(details, idx) };
      }
    }
    var nodes = Array.from(root.querySelectorAll("a[href], button, summary, [tabindex]:not([tabindex='-1'])"));
    var pos = nodes.indexOf(active);
    if (pos >= 0) return { by: "index", tag: tag, text: active.textContent.trim(), pos: pos };
    return null;
  }

  function restoreFocusTarget(root, target) {
    if (!target) return;
    var match = null;
    if (target.by === "id") {
      match = document.getElementById(target.value);
    } else if (target.by === "href") {
      var links = root.querySelectorAll("a[href]");
      for (var i = 0; i < links.length; i++) {
        if (links[i].getAttribute("href") === target.value) {
          match = links[i];
          if (links[i].textContent.trim() === target.text) break;
        }
      }
    } else if (target.by === "detail") {
      var all = root.querySelectorAll("details");
      for (var j = 0; j < all.length; j++) {
        if (detailKey(all[j], j) === target.value) {
          match = all[j].querySelector("summary");
          break;
        }
      }
    } else if (target.by === "index") {
      var nodes = root.querySelectorAll("a[href], button, summary, [tabindex]:not([tabindex='-1'])");
      var candidate = nodes[target.pos];
      if (candidate && candidate.tagName === target.tag && candidate.textContent.trim() === target.text) {
        match = candidate;
      }
    }
    if (match && typeof match.focus === "function") match.focus({ preventScroll: true });
  }

  function start() {
    var root = findRoot();
    if (!root) return;
    var url = root.getAttribute("data-sse-url");
    if (!url) return;

    var source = new window.EventSource(url);
    function suppressPollWhileLive(evt) {
      if (source.readyState !== window.EventSource.OPEN) return;
      var current = findRoot();
      var detail = evt.detail;
      var elt = (detail && detail.ctx && detail.ctx.sourceElement) || (detail && detail.elt);
      if (current && elt === current) evt.preventDefault();
    }
    document.addEventListener("htmx:before:request", suppressPollWhileLive);
    document.addEventListener("htmx:beforeRequest", suppressPollWhileLive);

    source.addEventListener("open", function () {
      setStatus("live", "● live");
    });
    source.addEventListener("fragment", function (evt) {
      try {
        var payload = JSON.parse(evt.data);
        var current = findRoot();
        if (!current || !payload || typeof payload.html !== "string") return;
        var focusTarget = captureFocusTarget(current);
        var openDetails = captureOpenDetails(current);
        var savedScroll = captureScroll(current);
        var tpl = document.createElement("template");
        tpl.innerHTML = payload.html.trim();
        var nextRoot = tpl.content.firstElementChild;
        if (!nextRoot) return;
        current.replaceWith(nextRoot);
        restoreOpenDetails(nextRoot, openDetails);
        restoreScroll(nextRoot, savedScroll);
        setStatus("live", "● live");
        if (window.htmx && typeof window.htmx.process === "function") {
          window.htmx.process(nextRoot);
        }
        restoreFocusTarget(nextRoot, focusTarget);
      } catch (_) {
        // Ignore malformed frame and wait for next update.
      }
    });
    source.addEventListener("error", function () {
      setStatus("reconnecting", "◌ reconnecting");
    });
    window.addEventListener("beforeunload", function () {
      source.close();
    });
  }

  function attachPaseoLauncher() {
    document.addEventListener("click", function (evt) {
      if (evt.defaultPrevented || evt.button !== 0 || evt.metaKey || evt.ctrlKey || evt.shiftKey || evt.altKey) {
        return;
      }
      var target = evt.target;
      var link = target && typeof target.closest === "function" ? target.closest("a[data-paseo-app]") : null;
      if (!link) return;
      var appUrl = link.getAttribute("data-paseo-app") || "";
      var webUrl = link.getAttribute("href") || "";
      if (appUrl.indexOf("paseo://") !== 0) return;
      if (webUrl.indexOf("https://") !== 0 && webUrl.indexOf("http://") !== 0) return;

      evt.preventDefault();
      var handled = false;
      var timer = null;
      var frame = null;

      function cleanup() {
        if (timer) {
          clearTimeout(timer);
          timer = null;
        }
        window.removeEventListener("blur", markHandled);
        document.removeEventListener("visibilitychange", onVisibility);
        if (frame && frame.parentNode) frame.parentNode.removeChild(frame);
        frame = null;
      }
      function markHandled() {
        handled = true;
        cleanup();
      }
      function onVisibility() {
        if (document.hidden) markHandled();
      }

      window.addEventListener("blur", markHandled, { once: true });
      document.addEventListener("visibilitychange", onVisibility);

      frame = document.createElement("iframe");
      frame.className = "paseo-launch-frame";
      frame.setAttribute("aria-hidden", "true");
      frame.setAttribute("tabindex", "-1");
      frame.src = appUrl;
      document.body.appendChild(frame);

      timer = setTimeout(function () {
        var stillHere =
          !handled && !document.hidden && (typeof document.hasFocus !== "function" || document.hasFocus());
        cleanup();
        if (stillHere) {
          var win = window.open(webUrl, "_blank", "noopener,noreferrer");
          if (!win) window.location.assign(webUrl);
        }
      }, 850);
    });
  }

  function boot() {
    attachPaseoLauncher();
    start();
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", boot);
  } else {
    boot();
  }
})();
