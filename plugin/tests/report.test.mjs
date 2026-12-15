import assert from "node:assert/strict";
import test from "node:test";
import {httpLink,inlineLinks,parseReport,incidentChoices} from "../shared/report.ts";

test("the service with a firing alert takes priority over its passing readiness",()=>{
  const result=parseReport([
    "Live application observations · 2026-11-27T14:00:00Z", "",
    "- Oracle [OPS]: readiness passing. Version: 2.",
    "  FIRING: LateEvent (warning).", "- Production [OPS]: access restricted (HTTP 403).",
    "- Lab autodeploy journal: api last successfully deployed revision abc.",
    "", "Owner blockers", "- OPS-12: Choose a window", "", "A new report note."
  ].join("\n"));
  assert.equal(result.observed,"2026-11-27T14:00:00Z");
  assert.deepEqual(result.observations.map(item=>item.finding),["Firing","Coverage gap"]);
  assert.match(result.observations[0].headline,/LateEvent/);
  assert.equal(result.revisions.length,1);
  assert.deepEqual(result.blockers,["OPS-12: Choose a window"]);
  assert.deepEqual(result.notes,["A new report note."]);
});

test("legacy private snapshot keeps its Grafana evidence and original links",()=>{
  const report=parseReport("Service [OPS] production: ready.\nGrafana: 2 rules need review out of 37 observed alert instances.\n  Normal (NoData): Requests.\n\n[Grafana](https://grafana.example/d/abc?orgId=2)\nMetrics query: http://metrics.example/api?q=%2B#range");
  assert.equal(report.observations[0].finding,"Needs review");
  assert.match(report.observations[0].lines[2],/Normal \(NoData\)/);
  assert.deepEqual(report.links.map(l=>l.href),["https://grafana.example/d/abc?orgId=2","http://metrics.example/api?q=%2B#range"]);
  assert.deepEqual(parseReport("Monitoring snapshot unavailable.").notes,["Monitoring snapshot unavailable."]);
});

test("inline links preserve destinations, surrounding prose and balanced parentheses",()=>{
  const home="https://grafana.example/d/(old)?from=now-1h&to=now#p";
  assert.deepEqual(inlineLinks("See [Charts]("+home+") or https://logs.example/a."),
    ["See ",{label:"Charts",href:home}," or ",{label:"https://logs.example/a",href:"https://logs.example/a"},"."]);
  assert.equal(httpLink("Unsafe","javascript:alert(1)"),undefined);
  assert.equal(httpLink("Unsafe","https://name:secret@example.com"),undefined);
});

test("an observed private readiness failure outranks an unrelated coverage gap",()=>{
  const report=parseReport("- Private snapshot [OPS]: NOT READY.\n  The exact deployed revision is unknown or stale.");
  assert.equal(report.observations[0].finding,"Check failed");
  assert.equal(report.observations[0].headline,"NOT READY.");
});

test("a new monitor routes to explicitly linked issues in its own project",()=>{
  const report={key:"OPS-1",related:["SHOP-3","PAY-1"]};
  const reading=parseReport("- Storefront [SHOP]: check failed.").observations[0];
  const rows=[
    {key:"SHOP-2",kind:"incident",related:["OPS-1"]},{key:"SHOP-3",kind:"incident"},
    {key:"PAY-1",kind:"incident"},{key:"SHOP-4",kind:"incident"},{key:"SHOP-5",kind:"intake"},
  ];
  assert.deepEqual(incidentChoices(report,reading,rows).map(row=>row.key),["SHOP-2","SHOP-3"]);
  assert.deepEqual(incidentChoices(report,{...reading,name:"Monitoring"},rows),[]);
});


import {compareReports} from "../shared/report-changes.ts";
const snapshot=(day,body)=>parseReport("Live application observations · 2026-11-"+day+"T14:00:00Z\n\n"+body);
test("multiple alert instances are compared by service and alert, separate from a passing probe",()=>{
  const last=snapshot(26,"- Store [SHOP] staging: readiness passing.\n  PENDING: LateEvent (warning).\n  FIRING: JobStopped (critical).");
  const now=snapshot(27,"- Store staging [SHOP]: readiness passing.\n  FIRING: LateEvent (critical).\n  FIRING: NewAlert (warning).");
  assert.deepEqual(compareReports(last,now).map(c=>[c.signal,c.kind]),[
    ["LateEvent","Changed"],["NewAlert","First seen"],["JobStopped","No fresh reading"]]);
});
test("only a later positive reading of the same check confirms recovery",()=>{
  const before=snapshot(26,"- API [OPS]: check failed (HTTP 503).\n  FIRING: PendingJobs (warning).");
  const after=snapshot(27,"- API [OPS]: ready (HTTP 200).\n  Normal (NoData): PendingJobs (warning).");
  assert.deepEqual(compareReports(before,after).map(c=>[c.signal,c.kind]),[
    ["Readiness","Recovered"],["PendingJobs","No fresh reading"]]);
  assert.equal(compareReports(before,snapshot(27,"- API [OPS]: access restricted (HTTP 403)."))[0].kind,"Changed");
  assert.equal(compareReports(before,snapshot(27,"Monitoring snapshot unavailable."))[0].kind,"No fresh reading");
});
test("a repeated private sample and a different project cannot clear an earlier alert",()=>{
  const first="- API [OPS]: ready.\n  Private observation: 2026-11-26T14:00:00Z.";
  const before=snapshot(26,first+"\n  FIRING: Down (warning).");
  const after=snapshot(27,first+"\n  Normal: Down (warning).\n- API [SHOP]: ready.\n  Normal: Down (warning).");
  assert.equal(compareReports(before,after)[0].kind,"No fresh reading");
  const fresh=snapshot(27,"- API [OPS]: ready.\n  Private observation: 2026-11-27T13:00:00Z.\n  FIRING: Down (critical).");
  assert.equal(compareReports(before,fresh)[0].kind,"Seen again");
  assert.equal(compareReports(snapshot(26,"No observations"),fresh),null);
});

test("order and duplicate samples cannot turn an earlier reading into recovery",()=>{
  const reading=(time,state)=>"- Shop [SHOP]: "+state+".\n  Private observation: 2026-11-26T"+time+":00Z.";
  for(const pair of [[reading("12:10","not ready"),reading("12:00","ready")],[reading("12:00","ready"),reading("12:10","not ready")]]) {
    const last=snapshot(26,pair.join("\n"));
    assert.equal(compareReports(last,snapshot(27,reading("12:05","ready")))[0].kind,"No fresh reading");
    assert.equal(compareReports(last,snapshot(27,"- Shop [SHOP]: ready."))[0].kind,"No fresh reading");
    assert.equal(compareReports(last,snapshot(27,reading("12:20","ready")))[0].kind,"No fresh reading");
    const current=reading("12:20","ready").replace("11-26","11-27");
    assert.equal(compareReports(last,snapshot(27,current))[0].kind,"Recovered");
    assert.equal(compareReports(last,snapshot(27,current.replace("11-27","11-28")))[0].kind,"No fresh reading");
  }
});
test("loss of a previously healthy probe is visible even when another remains healthy",()=>{
  const before=snapshot(26,"- API A [OPS]: ready.\n- API B [OPS]: ready.");
  const after=snapshot(27,"- API B [OPS]: ready.");
  assert.deepEqual(compareReports(before,after).map(r=>[r.service,r.kind]),[["API A","No fresh reading"]]);
});
