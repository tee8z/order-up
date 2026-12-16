/* Shared by Builder, Health and Fleet. All timestamps and durations are milliseconds. */
(() => {
  "use strict";

  const HOUR = 3600000, DAY = 24 * HOUR, LIMIT = 31 * DAY;
  const ranges = { "2h": 2 * HOUR, "6h": 6 * HOUR, "24h": DAY, "7d": 7 * DAY };
  const kinds = {
    queue: ["◷", "Queue"], admit: ["⇥", "Admission"], provision: ["◇", "Provision"],
    setup: ["⚙", "Setup"], coding: ["⌘", "Coding"], run: ["▶", "Run"],
    verify: ["✓", "Verify"], review: ["◎", "Review"], land: ["⚑", "Landing"],
    cleanup: ["↲", "Cleanup"], planning: ["≡", "Planning"], rework: ["↻", "Rework"],
    blocked: ["!", "Blocked"], completed: ["✓", "Completed"], cancelled: ["×", "Cancelled"],
    infra: ["⚠", "Infrastructure failure"]
  };
  const groups = {
    agent: "Agent", feature: "Feature", workstream: "Workstream", repo: "Repository",
    worker: "Worker / local slot", model: "Provider / model", developer: "Developer"
  };
  const node = (tag, cls, text) => {
    const el = document.createElement(tag);
    if (cls) el.className = cls;
    if (text != null) el.textContent = text;
    return el;
  };
  function button(label, title, click, cls = "rt-control") {
    const b = node("button", cls, label);
    b.type = "button";
    b.title = title;
    b.setAttribute("aria-label", title);
    b.addEventListener("click", click);
    return b;
  }
  function field(label, input) {
    const wrap = node("label", "rt-label", label);
    input.setAttribute("aria-label", label);
    wrap.append(input);
    return wrap;
  }
  function duration(ms) {
    if (!ms) return "0s";
    if (ms < 1000) return ms + "ms";
    if (ms < 60000) return +(ms / 1000).toFixed(2) + "s";
    const min = Math.floor(ms / 60000);
    if (min < 60) return min + "m " + Math.floor(ms % 60000 / 1000) + "s";
    return Math.floor(min / 60) + "h " + min % 60 + "m";
  }
  const iso = ms => new Date(ms).toISOString();
  const stamp = ms => iso(ms).slice(0, -1).replace("T", " ") + " UTC";
  const identity = (s, id = s.id) => JSON.stringify([s.developer, s.repo, !!s.slot_evidence, id]);
  const kindName = kind => Object.hasOwn(kinds, kind) ? kinds[kind][1] : kind;
  function phase(s) {
    const reason = s.failure_category || s.end_reason || "";
    if (/infra|lost|evicted|preempted|expired|provision_failed/i.test(reason)) return "infra";
    if (/cancel|abort|supersed/i.test(reason)) return "cancelled";
    if (s.failure_category || /blocked|failed|rejected|timeout|timed_out|^(fail|hung|error|changes_requested)$/i.test(reason)) return "blocked";
    if (s.kind === "land" && /^(passed|success|succeeded|merged|landed|completed)$/i.test(reason)) return "completed";
    if (s.kind === "coding" && (s.attempt > 1 || s.stage === "rework")) return "rework";
    return Object.hasOwn(kinds, s.kind) ? s.kind : "planning";
  }
  function groupName(s, group) {
    const worker = s.slot != null ? "Slot " + s.slot : s.worker || s.claim_name || s.claim_uid;
    switch (group) {
      case "agent": return s.agent || worker || s.role || "Unassigned";
      case "workstream": return s.workstream_id || "No workstream";
      case "worker": return worker || s.node_name || "Unassigned";
      case "model": return [s.provider, s.model].filter(Boolean).join(" / ") || "Unspecified";
      default: return s[group] || "No " + groups[group].toLowerCase();
    }
  }

  // Preserve original bounds for evidence. A stale heartbeat ends known occupancy.
  function clip(spans, from, to, now) {
    const result = [];
    for (const s of spans) {
      const end = s.end_ms ?? (s.stale ? Math.min(s.observed_ms, now) : now);
      const a = Math.max(from, s.start_ms), b = Math.min(to, end);
      if (Number.isFinite(a) && Number.isFinite(b) && b >= a) {
        result.push({ ...s, a, b, end, key: identity(s), phase: phase(s) });
      }
    }
    return result.sort((x, y) => x.a - y.a || y.b - x.b);
  }

  // The spans are start-ordered. Subtract each parent's union of child ranges
  // once, while parallel siblings still contribute their individual task time.
  function totals(spans) {
    // A standalone gate is secondary evidence only for the same phase
    // of the same local run. Recompute after filtering so a hidden span
    // never subtracts visible work. Charge uncovered portions of a gate.
    const local = new Map(), children = new Map();
    const run = s => JSON.stringify([s.developer, s.repo, s.run_id, s.kind]);
    const slots = s => s.slot_evidence && s.run_id;

    let last = 0, execution = 0, queue = 0;
    for (const s of spans) {
      if (!s.slot_evidence && s.runtime === "local" && s.run_id) {
        const key = run(s);
        if (!local.has(key)) local.set(key, []);
        local.get(key).push(s);
      }
      if (s.parent_id == null) continue;
      const key = identity(s, s.parent_id);
      if (!children.has(key)) children.set(key, []);
      children.get(key).push(s);
    }
    for (const s of spans) {
      last = Math.max(last, s.b);
      let own = s.b - s.a, cursor = s.a;
      const covered = slots(s) ? local.get(run(s)) : children.get(s.key);
      for (const child of covered || []) {
        const right = Math.min(s.b, child.b);
        own -= Math.max(0, right - Math.max(cursor, child.a));
        cursor = Math.max(cursor, right);
      }
      if (s.slot_evidence) {
        s.duplicate = own === 0 && s.b > s.a;
        s.charged = own;
      }
      if (s.kind === "queue") queue += own;
      else execution += own;
    }
    return { elapsed: spans.length ? last - spans[0].a : 0, execution, queue };
  }

  // At low resolution combine only short, finished intervals in the same
  // time bin and phase. Expansion or zoom restores the original records.
  function aggregate(spans, from, width) {
    if (width <= DAY) return spans;
    const bins = new Map(), items = [];
    for (const s of spans) {
      const bin = t => Math.floor((t - from) / width * 72);
      if (s.slot_evidence || s.end_ms == null || bin(s.a) !== bin(s.b)) {
        items.push(s);
        continue;
      }
      const key = [s.kind, s.phase, bin(s.a)].join("/");
      if (!bins.has(key)) {
        const item = { ...s, count: 1 };
        bins.set(key, item);
        items.push(item);
      } else {
        const item = bins.get(key);
        item.count++;
        item.b = Math.max(item.b, s.b);
      }
    }
    return items;
  }

  function resultOf(s) {
    if (s.end_ms == null) return s.stale ? "Stale · last observation" : "In progress";
    return s.failure_category || s.end_reason || "Ended without a verdict";
  }
  function summary(s) {
    if (s.count > 1) {
      return s.count + " × " + kindName(s.kind) + " · " + stamp(s.a) + " – " + stamp(s.b) + " · Zoom for details";
    }
    return [s.repo, s.slot_evidence && "Slot observation", s.agent || s.worker || s.role, kindName(s.kind), s.gate, s.queue_reason,
      s.attempt != null && "Attempt " + s.attempt, resultOf(s),
      stamp(s.start_ms) + " – " + stamp(s.end), duration(s.end - s.start_ms)].filter(Boolean).join(" · ");
  }
  function evidence(dialog, s) {
    const close = button("Close", "Close evidence", () => dialog.close());
    const title = node("h3", "", kindName(s.kind) + " · " + s.repo);
    const list = node("dl", "rt-evidence");
    function add(key, value, unit = "") {
      if (value == null || value === "") return;
      list.append(node("dt", "", key), node("dd", "", String(value) + unit));
    }
    if (s.slot_evidence) add("Evidence", "Local slot history · " + duration(s.charged) + " counted in this view");
    add("Result", resultOf(s));
    add("Start", stamp(s.start_ms));
    add(s.end_ms == null ? (s.stale ? "Last seen" : "As of") : "End", stamp(s.end));
    add("Duration", duration(s.end - s.start_ms));
    if (s.a !== s.start_ms || s.b !== s.end) add("In view", duration(s.b - s.a));
    add("Wait reason", s.queue_reason);
    add("Gate", s.gate);
    add("Attempt", s.attempt);
    add("Agent", s.agent);
    add("Role", s.role);
    add("Developer", s.developer);
    add("Feature", s.feature);
    add("Workstream", s.workstream_id);
    add("Stage", s.stage);
    add("Run", s.run_id);
    add("SHA", s.sha);
    add("PR", s.pr);
    add("Runtime", s.runtime);
    add("Worker", s.worker);
    add("Slot", s.slot);
    add("Node", s.node_name);
    add("Claim", s.claim_name || s.claim_uid);
    add("Provider", s.provider);
    add("Model", s.model);
    add("Requested CPU", s.requested_cpu_millis, " mCPU");
    add("Measured CPU", s.measured_cpu_millis, " mCPU");
    add("Requested memory", s.requested_mem_mib, " MiB");
    add("Measured memory", s.measured_mem_mib, " MiB");
    for (const [label, tests] of [["Failed tests", s.failed_tests], ["Hung tests", s.hung_tests]]) {
      if (!tests?.length) continue;
      const items = node("ul");
      for (const test of tests) items.append(node("li", "", test));
      const value = node("dd");
      value.append(items);
      list.append(node("dt", "", label), value);
    }
    add("Reviews", s.reviews);
    add("Retries", s.retries);
    dialog.replaceChildren(close, title, list);
    if (typeof s.run_url === "string" && /^\/runs\/[^/?#\\]+$/.test(s.run_url)) {
      const link = node("a", "rt-link", "Open run");
      link.href = s.run_url;
      dialog.append(link);
    }
    dialog.showModal();
  }

  function mount(root) {
    const endpoint = new URL(root.dataset.repositoryTimeline, location.href);
    if (endpoint.origin !== location.origin) return;
    const expanded = new Set(), repos = new Set();
    if (root.dataset.repo) repos.add(root.dataset.repo);
    let live = true, width = ranges["2h"], to = Date.now(), skew = 0;
    let data, request, timer, suspendedRequest = false;
    const disclosures = [];
    for (let el = root.closest("details"); el; el = el.parentElement?.closest("details")) {
      disclosures.push(el);
    }
    const collapsed = () => disclosures.some(el => !el.open);
    const panel = node("div", "rt-panel");
    const header = node("div", "rt-line");
    const status = node("span", "rt-status");
    status.setAttribute("role", "status");
    const actions = {};
    function action(name, text, title, click) {
      const b = button(text, title, click);
      b.dataset.action = name;
      actions[name] = b;
      return b;
    }
    const clock = () => Date.now() + skew;
    const toolbar = node("div", "rt-line");
    const presets = node("div", "rt-set");
    for (const [name, size] of Object.entries(ranges)) {
      const b = button(name, name, () => move(live ? clock() : to, size, live));
      b.dataset.range = name;
      presets.append(b);
    }
    const nav = node("div", "rt-set");
    const zoom = size => move(live ? clock() : to + (size - width) / 2, size, live);
    nav.append(
      action("earlier", "←", "Pan earlier", () => move(to - width / 2, width)),
      action("zoom-out", "−", "Zoom out", () => zoom(Math.min(LIMIT, width * 2))),
      action("zoom-in", "+", "Zoom in", () => zoom(Math.max(60000, width / 2))),
      action("later", "→", "Pan later", () => move(to + width / 2, width)),
      action("now", "Now", "Jump to now", () => move(clock(), width, true))
    );
    const pause = action("pause", "Pause", "Pause live updates", () => {
      if (!live) return move(clock(), width, true);
      live = false;
      clearTimeout(timer);
      if (data && !request && !status.classList.contains("rt-warning")) status.textContent = "Paused";
      syncControls();
    });
    header.append(node("h2", "rt-heading", "Repository timeline"), status, pause);

    const custom = node("form", "rt-line rt-custom");
    custom.hidden = true;
    const start = node("input"), end = node("input");
    for (const input of [start, end]) {
      input.type = "datetime-local";
      input.required = true;
      input.step = "1";
      input.addEventListener("input", () => end.setCustomValidity(""));
    }
    const apply = node("button", "rt-control", "Apply");
    apply.type = "submit";
    custom.append(field("From (UTC)", start), field("To (UTC)", end), apply);
    custom.addEventListener("submit", e => {
      e.preventDefault();
      const size = end.valueAsNumber - start.valueAsNumber;
      if (size < 60000 || size > LIMIT || start.valueAsNumber < 0 || end.valueAsNumber > clock()) {
        end.setCustomValidity("Choose a past UTC range of 1 minute to 31 days, starting in 1970 or later.");
        end.reportValidity();
        return;
      }
      move(end.valueAsNumber, size);
    });
    const customToggle = action("custom", "Custom", "Custom range", () => {
      custom.hidden = !custom.hidden;
      customToggle.setAttribute("aria-expanded", String(!custom.hidden));
      if (custom.hidden) return;
      start.value = iso(to - width).slice(0, 19);
      end.value = iso(to).slice(0, 19);
      end.setCustomValidity("");
      start.focus();
    });
    toolbar.append(presets, customToggle, nav);
    const dates = node("span", "rt-dates");
    toolbar.append(dates);

    const filters = node("div", "rt-line rt-filters");
    const repo = node("select"), group = node("select"), stage = node("select"), feature = node("select");
    function options(select, pairs, selected = select.value) {
      if (selected && !pairs.some(([value]) => value === selected)) pairs.push([selected, selected]);
      select.replaceChildren(...pairs.map(([value, text]) => new Option(text, value, false, value === selected)));
    }
    function repoOptions(selected) {
      options(repo, [["", "All projects"], ...[...repos].sort().map(r => [r, r])], selected);
    }
    repoOptions(root.dataset.repo || "");
    const defaultGroup = () => repo.value ? "agent" : "repo";
    options(group, Object.entries(groups).filter(([key]) => key !== "developer"), defaultGroup());
    options(stage, [["", "All stages"]]);
    options(feature, [["", "All features"]]);
    const featureField = field("Feature", feature);
    filters.append(field("Repository", repo), field("Group by", group), field("Stage", stage), featureField);
    repo.addEventListener("change", () => {
      group.value = defaultGroup();
      load();
    });
    for (const select of [group, stage, feature]) select.addEventListener("change", draw);

    const metrics = node("div", "rt-line rt-metrics");
    const values = {};
    for (const [key, label] of Object.entries({ elapsed: "Elapsed", execution: "Task time", queue: "Queue" })) {
      const value = node("strong", "", "—");
      value.dataset.total = key;
      values[key] = value;
      const metric = node("span", "", label + " ");
      metric.append(value);
      metrics.append(metric);
    }
    const count = node("span", "rt-count");
    metrics.append(count);
    const sources = node("div", "rt-line rt-sources");
    const notice = node("div", "rt-notice");
    const retry = action("retry", "Retry", "Retry timeline", () => load());
    const chart = node("div", "rt-chart");
    chart.setAttribute("role", "region");
    chart.setAttribute("aria-label", "Timeline rows in UTC");
    chart.tabIndex = 0;
    const detail = node("div", "rt-detail");
    const dialog = node("dialog", "rt-drawer");
    dialog.setAttribute("aria-label", "Interval evidence");
    panel.append(header, toolbar, custom, filters, metrics, notice, chart, detail, sources, dialog);
    root.replaceChildren(panel);

    function syncControls() {
      pause.textContent = live ? "Pause" : "Follow live";
      pause.title = live ? "Pause live updates" : "Follow live";
      pause.setAttribute("aria-label", pause.title);
      for (const b of presets.children) {
        b.setAttribute("aria-pressed", String(width === ranges[b.dataset.range]));
      }
      actions["zoom-in"].disabled = width <= 60000;
      actions["zoom-out"].disabled = width >= LIMIT;
      actions.later.disabled = live || to >= clock() - 1000;
      custom.hidden = true;
      customToggle.setAttribute("aria-expanded", "false");
    }
    function move(until, size, follow = false) {
      width = Math.round(size);
      to = Math.max(width, Math.min(clock(), Math.round(until)));
      live = follow;
      syncControls();
      load();
    }

    function draw() {
      if (!data) return;
      const { from, until, spans } = data;
      const size = until - from;
      const filtered = spans.filter(s => (!stage.value || s.kind === stage.value || "phase:" + s.phase === stage.value || "stage:" + s.stage === stage.value)
        && (!feature.value || s.feature === feature.value));
      const rows = new Map();
      for (const s of filtered) {
        const name = groupName(s, group.value);
        if (!rows.has(name)) rows.set(name, []);
        rows.get(name).push(s);
      }
      const used = new Set(filtered.map(s => s.phase));
      const stale = filtered.filter(s => s.stale && s.end_ms == null).length;
      // A local slot overlay can describe work already timed by the controller.
      const measured = totals(filtered);
      const work = filtered.filter(s => !s.duplicate);
      for (const [key, ms] of Object.entries(measured)) {
        values[key].textContent = duration(ms);
        values[key].dataset.ms = ms;
      }
      const observations = filtered.length - work.length;
      count.textContent = [work.length + " intervals", observations && observations + " slot observations",
        stale && stale + " stale"].filter(Boolean).join(" · ");
      const hint = () => {
        detail.replaceChildren();
        for (const key of used) {
          const tag = node("span", "rt-key", kinds[key].join(" "));
          tag.dataset.phase = key;
          detail.append(tag);
        }
        if (stale) detail.append(node("span", "", "┊ Stale · ends at last observation"));
      };
      hint();
      const top = chart.scrollTop, left = chart.scrollLeft;
      const followEdge = live && chart.scrollWidth - chart.clientWidth - left < 2;
      const focus = chart.contains(document.activeElement) && document.activeElement.dataset.key;
      let restore;
      const grid = node("div", "rt-grid");
      const axis = node("div", "rt-axis");
      const ticks = node("div", "rt-ticks");
      for (let i = 0; i <= 5; i++) {
        const time = iso(from + size * i / 5);
        const label = size > 2 * DAY ? time.slice(5, 10) : time.slice(11, size < 5 * 60000 ? 19 : 16);
        ticks.append(node("span", "", label));
      }
      axis.append(node("strong", "", groups[group.value] + " · UTC"), ticks);
      grid.append(axis);
      for (const [name, members] of [...rows].sort(([a], [b]) => a.localeCompare(b))) {
        const row = node("div", "rt-row");
        const rowKey = JSON.stringify([group.value, name]);
        const open = expanded.has(rowKey);
        const toggle = button((open ? "▾ " : "▸ ") + name, name + " · " + members.length + " intervals", () => {
          if (open) expanded.delete(rowKey);
          else expanded.add(rowKey);
          draw();
        }, "rt-expand");
        toggle.dataset.key = rowKey;
        toggle.setAttribute("aria-expanded", String(open));
        if (focus === rowKey) restore = toggle;
        const track = node("div", "rt-track");
        const lanes = [];
        for (const s of open ? members : aggregate(members, from, size)) {
          // Reserve a click target for very short intervals, keeping the
          // visible mark at the original time, even at the right edge.
          const start = (s.a - from) / size, finish = (s.b - from) / size;
          const hit = 0.022;
          const x = Math.min(1 - hit, start);
          let lane = open ? -1 : lanes.findIndex(right => right <= x);
          if (lane < 0) lane = lanes.length;
          const right = Math.max(x + hit, finish);
          lanes[lane] = right;
          const label = summary(s);
          const text = kinds[s.phase][0] + " " + (s.count > 1 ? s.count + " × " : "") + kindName(s.kind);
          const bar = button(text, label, () => {
            if (s.count > 1) {
              const zoomSize = Math.min(DAY, size / 24);
              move((s.a + s.b + zoomSize) / 2, zoomSize);
            } else evidence(dialog, s);
          }, "rt-bar");
          bar.dataset.key = s.key;
          bar.dataset.phase = s.phase;
          bar.style.setProperty("--x", x * 100 + "%");
          bar.style.setProperty("--w", (right - x) * 100 + "%");
          bar.style.setProperty("--lane", lane);
          if (finish - start < hit) {
            bar.classList.add("rt-marker");
            bar.style.setProperty("--mark-x", (start - x) / hit * 100 + "%");
            bar.style.setProperty("--mark-w", (finish - start) / hit * 100 + "%");
          }
          if (s.slot_evidence) bar.classList.add("rt-observation");
          if (s.end_ms == null) bar.dataset.state = s.stale ? "stale" : "open";
          if (s.start_ms < from) bar.classList.add("rt-before");
          if (s.end > until) bar.classList.add("rt-after");
          const show = () => { detail.textContent = label; };
          bar.addEventListener("focus", show);
          bar.addEventListener("blur", hint);
          bar.addEventListener("mouseenter", show);
          bar.addEventListener("mouseleave", () => { if (!bar.matches(":focus")) hint(); });
          if (!s.count || s.count === 1) bar.setAttribute("aria-haspopup", "dialog");
          if (focus === s.key) restore = bar;
          track.append(bar);
          if (open) {
            const annotation = node("div", "rt-annotation", label);
            annotation.style.setProperty("--lane", lane);
            track.append(annotation);
          }
        }
        track.style.setProperty("--rows", lanes.length);
        row.append(toggle, track);
        grid.append(row);
      }
      if (!filtered.length) {
        grid.append(node("p", "rt-empty", spans.length ? "No intervals match these filters." :
          "No observations in this range. Try a wider window or check source coverage."));
      }
      chart.replaceChildren(grid);
      if (focus) (restore || chart).focus({ preventScroll: true });
      chart.scrollTop = top;
      chart.scrollLeft = followEdge ? chart.scrollWidth : left;
    }

    // Keyboard shortcuts also work when a lane contains many tiny intervals.
    chart.addEventListener("keydown", e => {
      if (!e.target.matches(".rt-bar") || e.altKey || e.ctrlKey || e.metaKey) return;
      if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(e.key)) return;
      const bars = [...chart.querySelectorAll(".rt-bar")];
      const index = bars.indexOf(e.target);
      const target = { ArrowLeft: index - 1, ArrowRight: index + 1, Home: 0, End: bars.length - 1 };
      e.preventDefault();
      bars[target[e.key]]?.focus();
    });

    function updateControls(page, partial) {
      const { spans, from, until } = data;
      for (const s of spans) repos.add(s.repo);
      repoOptions(repo.value);
      if (!page.fleet && group.value === "developer") group.value = defaultGroup();
      options(group, Object.entries(groups).filter(([name]) => page.fleet || name !== "developer"));
      const distinct = key => [...new Set(spans.map(s => s[key]).filter(Boolean))].sort();
      const phases = distinct("kind");
      options(stage, [["", "All stages"], ...phases.map(k => [k, kindName(k)]),
        ...distinct("phase").filter(k => !phases.includes(k) && !distinct("stage").includes(k))
          .map(k => ["phase:" + k, kindName(k)]),
        ...distinct("stage").filter(k => !phases.includes(k)).map(k => ["stage:" + k, k])]);
      options(feature, [["", "All features"], ...distinct("feature").map(f => [f, f])]);
      featureField.hidden = feature.options.length <= 1;
      dates.textContent = iso(from).slice(0, 16).replace("T", " ") + " – " +
        iso(until).slice(0, 16).replace("T", " ") + " UTC";
      notice.textContent = partial ? "Partial results · totals cover only the loaded intervals. Narrow the range or select one repository." : "";
      sources.replaceChildren();
      for (const source of page.sources || []) {
        const warning = /lagging|stale|gap|missing|unknown|unavailable|offline|error|partial/i.test(source.status);
        const lag = source.lag_ms != null ? " · lag " + duration(source.lag_ms) : "";
        sources.append(node("span", warning ? "rt-warning" : "", (warning ? "⚠ " : "") +
          source.name + " · " + source.status + lag));
      }
    }

    // One in-flight snapshot, with an unchanged window across pages. Bound
    // network work and DOM size even if a source repeats a cursor or event.
    async function load(refresh = false) {
      clearTimeout(timer);
      request?.abort();
      if (collapsed()) return;
      suspendedRequest = false;
      const current = new AbortController();
      request = current;
      const until = refresh ? clock() : to;
      const from = until - width;
      const url = new URL(endpoint);
      url.searchParams.set("from_ms", from);
      url.searchParams.set("to_ms", until);
      if (repo.value) url.searchParams.set("repo", repo.value);
      else url.searchParams.delete("repo");
      if (!refresh || !data) status.textContent = "Loading…";
      const spans = new Map(), sourceRows = new Map();
      let offset = 0, first, denied = false;
      const deadline = setTimeout(() => current.abort(), 30000);
      try {
        for (let i = 0; i < 20 && offset != null; i++) {
          url.searchParams.set("offset", offset);
          const response = await fetch(url, { signal: current.signal, cache: "no-store", redirect: "error" });
          denied = response.status === 401 || response.status === 403;
          if (!response.ok) throw new Error("Timeline unavailable");
          const page = await response.json();
          if (request !== current || collapsed()) return;
          if (!first) first = page;
          for (const source of page.sources || []) sourceRows.set(source.name, source);
          for (const span of page.spans) spans.set(identity(span), span);
          if (page.next_offset != null && !(page.next_offset > offset)) break;
          offset = page.next_offset;
        }
        skew = first.now_ms - Date.now();
        to = until;
        data = { from, until, spans: clip(spans.values(), from, until, first.now_ms) };
        updateControls({ fleet: first.fleet, sources: sourceRows.values() }, offset != null);
        draw();
        status.textContent = live ? "● Live" : "Paused";
        status.classList.remove("rt-warning");
      } catch {
        if (request !== current) return;
        status.textContent = "⚠ Update failed";
        status.classList.add("rt-warning");
        if (denied) {
          if (dialog.open) dialog.close();
          dialog.replaceChildren();
          repos.clear();
          expanded.clear();
          repoOptions("");
          options(feature, [["", "All features"]], "");
          options(stage, [["", "All stages"]], "");
          options(group, Object.entries(groups).filter(([key]) => key !== "developer"), defaultGroup());
        }
        if (!refresh || denied) {
          data = null;
          chart.replaceChildren();
          dates.textContent = count.textContent = detail.textContent = sources.textContent = "";
          for (const value of Object.values(values)) {
            value.textContent = "—";
            delete value.dataset.ms;
          }
        }
        notice.replaceChildren(data ? "Last snapshot shown. " : "Timeline unavailable. ", retry);
      } finally {
        clearTimeout(deadline);
        if (request === current) {
          request = null;
          if (live && !collapsed()) timer = setTimeout(follow, 15000);
        }
      }
    }
    function follow() {
      if (!live || collapsed()) return;
      if (document.hidden || dialog.open || !custom.hidden) timer = setTimeout(follow, 15000);
      else load(true);
    }
    function suspend() {
      clearTimeout(timer);
      if (request) suspendedRequest = true;
      request?.abort();
      request = null;
      if (dialog.open) dialog.close();
    }
    function visibility() {
      if (collapsed()) suspend();
      else if (!request && (live || !data || suspendedRequest)) load(live);
    }
    for (const el of disclosures) el.addEventListener("toggle", visibility);
    syncControls();
    if (!collapsed()) load();
    return () => {
      suspend();
      for (const el of disclosures) el.removeEventListener("toggle", visibility);
    };
  }

  // HTMX history restores and SSE swaps can replace an ancestor without
  // processing scripts. Dispose detached instances before mounting replacements.
  const selector = "[data-repository-timeline]";
  const instances = new Map();
  function reconcile() {
    for (const [root, dispose] of instances) {
      if (!root.isConnected || !root.querySelector(".rt-panel")) {
        dispose();
        instances.delete(root);
      }
    }
    for (const root of document.querySelectorAll(selector)) {
      if (!instances.has(root)) instances.set(root, mount(root));
    }
  }
  const observer = new MutationObserver(records => {
    if (records.some(r => !r.target.closest?.(".rt-panel"))) reconcile();
  });
  function start() {
    observer.observe(document.documentElement, { subtree: true, childList: true });
    reconcile();
  }
  window.addEventListener("pagehide", () => {
    observer.disconnect();
    for (const dispose of instances.values()) dispose();
    instances.clear();
  });
  window.addEventListener("pageshow", event => { if (event.persisted) start(); });
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start, { once: true });
  else start();
})();
