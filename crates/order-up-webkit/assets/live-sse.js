/* order up real-time SSE updater (strict CSP: script-src 'self', zero inline code).
 * Connects to [data-sse-url] when present, pauses redundant htmx periodic polling while live,
 * preserves open <details> state and active form inputs, and falls back to htmx polling on drop. */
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

  var SCROLL_SELECTOR = ".table-wrap, .flow-rail, .flow-pipeline, pre.log-tail, .flow-graph-scroll";

  function captureScroll(root) {
    var saved = [];
    var els = root.querySelectorAll(SCROLL_SELECTOR);
    for (var i = 0; i < els.length; i++) {
      var el = els[i];
      if (el.scrollLeft > 0 || el.scrollTop > 0) {
        saved.push({ idx: i, left: el.scrollLeft, top: el.scrollTop });
      }
    }
    return saved;
  }

  function restoreScroll(root, saved) {
    if (!saved || saved.length === 0) return;
    var els = root.querySelectorAll(SCROLL_SELECTOR);
    for (var i = 0; i < saved.length; i++) {
      var item = saved[i];
      var el = els[item.idx];
      if (el) {
        el.scrollLeft = item.left;
        el.scrollTop = item.top;
      }
    }
  }

  function hasFocusedFormControl(root) {
    var active = document.activeElement;
    if (!active || !root.contains(active)) return false;
    var tag = active.tagName;
    return tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT";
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
    var selector = "a[href], button, summary, [tabindex]:not([tabindex='-1'])";
    var nodes = Array.from(root.querySelectorAll(selector));
    var pos = nodes.indexOf(active);
    if (pos >= 0) {
      return { by: "index", tag: tag, text: active.textContent.trim(), pos: pos };
    }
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
    if (match && typeof match.focus === "function") {
      match.focus({ preventScroll: true });
    }
  }

  function applyOob(oobHtml) {
    if (!oobHtml) return;
    var tpl = document.createElement("template");
    tpl.innerHTML = oobHtml;
    var children = Array.from(tpl.content.children);
    for (var i = 0; i < children.length; i++) {
      var next = children[i];
      if (!next.id) continue;
      next.removeAttribute("hx-swap-oob");
      var existing = document.getElementById(next.id);
      if (!existing || existing.outerHTML === next.outerHTML) continue;
      var oobFocus = captureFocusTarget(existing);
      existing.replaceWith(next);
      if (window.htmx && typeof window.htmx.process === "function") {
        window.htmx.process(next);
      }
      restoreFocusTarget(next, oobFocus);
    }
  }

  function start() {
    var root = findRoot();
    if (!root) return;
    var url = root.getAttribute("data-sse-url");
    if (!url) return;

    var source = null;
    var pending = null;

    function applyPayload(payload) {
      var current = findRoot();
      if (!current || !payload || typeof payload.html !== "string") return;
      if (hasFocusedFormControl(current)) {
        pending = payload;
        return;
      }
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
      applyOob(payload.oob);
      setStatus("live", "● live");
      if (window.htmx && typeof window.htmx.process === "function") {
        window.htmx.process(nextRoot);
      }
      restoreFocusTarget(nextRoot, focusTarget);
    }

    document.addEventListener("focusout", function () {
      if (!pending) return;
      var saved = pending;
      pending = null;
      setTimeout(function () {
        var current = findRoot();
        if (current && !hasFocusedFormControl(current)) {
          applyPayload(saved);
        } else {
          pending = saved;
        }
      }, 60);
    });

    // While SSE is open, suppress redundant periodic htmx polling on the root container
    // (explicit button clicks and form submissions remain untouched).
    // Supports htmx 4.0 (`htmx:before:request` / `evt.detail.ctx.sourceElement`) and htmx 2 fallback.
    function suppressPollWhileLive(evt) {
      if (!source || source.readyState !== window.EventSource.OPEN) return;
      var current = findRoot();
      var detail = evt.detail;
      var elt = (detail && detail.ctx && detail.ctx.sourceElement) || (detail && detail.elt);
      if (current && elt === current) {
        evt.preventDefault();
      }
    }
    document.addEventListener("htmx:before:request", suppressPollWhileLive);
    document.addEventListener("htmx:beforeRequest", suppressPollWhileLive);

    source = new window.EventSource(url);
    source.addEventListener("open", function () {
      setStatus("live", "● live");
    });
    source.addEventListener("fragment", function (evt) {
      try {
        applyPayload(JSON.parse(evt.data));
      } catch (_) {
        // Ignore malformed frame and wait for next update.
      }
    });
    source.addEventListener("error", function () {
      setStatus("reconnecting", "◌ reconnecting");
    });

    window.addEventListener("beforeunload", function () {
      if (source) source.close();
    });
  }

  // Native Paseo app launcher with automatic HTTPS web/PWA fallback when no OS handler responds.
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

      // Launch via hidden paseo:-only frame (CSP: frame-src paseo:) so browsers without a
      // registered paseo:// handler never clobber the active tab before falling back to web/PWA.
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
