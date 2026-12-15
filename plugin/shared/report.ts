// Read the dated text produced by triage.py, including earlier unindented snapshots.
export type ReportLink = { label: string; href: string };
export type Finding = "Firing" | "Check failed" | "Needs review" | "Coverage gap" | "Ready" | "Observed";
export type Observation = { name: string; lines: string[]; finding: Finding; headline: string };

export function httpLink(label: string, href: string): ReportLink | undefined {
  if (!/^https?:\/\//i.test(href) || /[\s\\]/.test(href)) return;
  try {
    const url = new URL(href);
    if (url.hostname && !url.username && !url.password) return { label, href };
  } catch { /* Unrecognised text stays readable. */ }
}

export function inlineLinks(text: string): (string | ReportLink)[] {
  const parts: (string | ReportLink)[] = [];
  // Match URLs separately from trailing prose. Balance parentheses in Markdown destinations.
  const starts = /(?:\[([^\]\n]+)\]\()?https?:\/\//gi;
  let offset = 0;
  for (let match = starts.exec(text); match; match = starts.exec(text)) {
    let end = starts.lastIndex, depth = 0;
    while (end < text.length && !/[\s<>"`]/.test(text[end])) {
      if (text[end] === "(") depth++;
      if (text[end] === ")") {
        if (depth === 0) break;
        depth--;
      }
      end++;
    }
    const markdown = match[1] !== undefined && text[end] === ")";
    const urlStart = match.index + (match[1] === undefined ? 0 : match[1].length + 3);
    const dest = text.slice(urlStart, end);
    const href = markdown ? dest : dest.replace(/[.,;!]+$/, "");
    const link = httpLink(match[1] || href, href);
    if (!link) continue;
    const start = markdown ? match.index : urlStart;
    if (start > offset) parts.push(text.slice(offset, start));
    parts.push(link);
    offset = markdown ? end + 1 : urlStart + href.length;
    starts.lastIndex = offset;
  }
  if (offset < text.length) parts.push(text.slice(offset));
  return parts;
}

const signals: [Finding, RegExp][] = [
  ["Firing", /^(?:FIRING|Alerting):/i],
  ["Check failed", /READINESS FAILING|METRICS SCRAPE FAILING|^SCRAPE FAILED:|^(?:check failed|not ready)\b/i],
  ["Needs review", /^PENDING:|^Grafana: [1-9]\d* rules? need review/i],
  ["Coverage gap", /COVERAGE GAP|access restricted|not covered|coverage is (?:unconfirmed|unknown|not available)|unknown or stale|no application scrape observed|check unavailable|unreachable|Normal \(NoData\)|alert states are unavailable/i],
  ["Ready", /^(?:readiness passing|ready\b)/i],
];

function observation(name: string, lines: string[]): Observation {
  for (const [finding, pattern] of signals) {
    const headline = lines.find(line => pattern.test(line));
    if (headline) return { name, lines, finding, headline };
  }
  return { name, lines, finding: "Observed", headline: lines[0] };
}

export function parseReport(text: string) {
  const observations: Observation[] = [];
  const revisions: string[] = [], blockers: string[] = [], notes: string[] = [], links: ReportLink[] = [];
  let observed = "", ownerSection = false, legacySnapshot = false;
  let current: {name: string; lines: string[]} | undefined;
  function flush() {
    if (current) observations.push(observation(current.name, current.lines));
    current = undefined;
    legacySnapshot = false;
  }
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim();
    if (!line) { flush(); ownerSection = false; continue; }
    if (line === "Owner blockers") { flush(); ownerSection = true; continue; }
    if (ownerSection) { blockers.push(line.replace(/^-\s+/, "")); continue; }
    if (line.startsWith("Live application observations · ")) {
      observed = line.slice("Live application observations · ".length); continue;
    }
    const markdown = /^\[([^\]]+)\]\((https?:\/\/\S+)\)$/i.exec(line);
    const source = /^([^:]+):\s+(https?:\/\/\S+)$/i.exec(line);
    const target = markdown || source;
    const link = target && httpLink(target[1], target[2]);
    if (link) { links.push(link); continue; }
    const service = /^-\s+(.+?):\s+(.+)$/.exec(line);
    const oldHeader = !/^\s/.test(raw) && /^([^:]+\[[A-Z][A-Z0-9]*\][^:]*):\s+(.+)$/.exec(line);
    const header = service || oldHeader;
    if (header) {
      flush();
      const [, name, status] = header;
      if (status.includes(" last successfully deployed revision ")) revisions.push(name + ": " + status);
      else { current = {name, lines:[status]}; legacySnapshot = !!oldHeader; }
      continue;
    }
    if (current && (/^\s/.test(raw) || (legacySnapshot && !/^(?:An HTTP |Other deployed |Review firing )/.test(line)))) {
      current.lines.push(line); continue;
    }
    flush();
    if (/^COVERAGE GAP\b/.test(line)) observations.push(observation("Monitoring", [line]));
    else notes.push(line);
  }
  flush();
  return { observed, observations, revisions, blockers, notes, links };
}

// A tracker relation covers a whole daily report. Several services can share its project.
type IssueRef = {key:string; kind?:string; related?:string[]};
export function incidentChoices(report:IssueRef, item:Observation, rows:IssueRef[]) {
  const project = /\[([A-Z][A-Z0-9]*)\]/.exec(item.name)?.[1];
  if (!project) return [];
  return rows.filter(row=>row.kind==="incident" && row.key.split("-")[0]===project &&
    (row.related?.includes(report.key) || report.related?.includes(row.key)));
}
