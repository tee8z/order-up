import assert from "node:assert/strict";
import {createHash} from "node:crypto";
import {existsSync, readFileSync} from "node:fs";
import test from "node:test";
import {register} from "node:module";
import fixture from "./fixtures/focus.json" with {type:"json"};
register("./tsx-test-loader.mjs", import.meta.url);
const {focusBoard,markCard,sections,staleObservation} = await import("../client/focus.ts");
const {buildAndonBoard,sidebarAttentionCount} = await import("../client/andon-view.ts");
const {buildCatchupBoard} = await import("../client/catchup-view.ts");

// Regenerate from the repository root, then update the digest in this test and workstreams.rs.
// cp plugin/tests/fixtures/focus.json crates/order-up-core/tests/fixtures/focus.generated.json
// sha256sum plugin/tests/fixtures/focus.json
test("canonical Focus fixture matches the generated Rust copy", () => {
  const canonical = readFileSync(new URL("./fixtures/focus.json", import.meta.url));
  // Only the filtered Nix plugin suite lacks crates. A missing mirror in a checkout is an error.
  const packaged = process.env.NIX_BUILD_TOP && process.env.out?.endsWith("-order-up-plugin-suite")
    && !existsSync(new URL("../../Cargo.toml", import.meta.url))
    && !existsSync(new URL("../../crates", import.meta.url));
  if (!packaged) {
    const mirror = new URL("../../crates/order-up-core/tests/fixtures/focus.generated.json", import.meta.url);
    assert.deepEqual(readFileSync(mirror), canonical);
  }
  assert.equal(createHash("sha256").update(canonical).digest("hex"),
    "8e4ba5cba0acb2b0b44cce514b75c369e97a67a54762d45cc7e139b70d9b6f60");
});

test("one API fixture drives tiles, sidebar and disjoint section filters",()=>{
  const input = {board:{projects:[],unfiled:[],pending:false,needsYou:fixture.items.map(item=>({
    title:"Same title",action:"retry",issueRef:null,owner:"owner",reason:"Stopped",...item
  }))},projects:[],workspaces:[],agents:[],builder:null,nowMs:fixture.nowMs};
  const andon = buildAndonBoard(input);
  const model = buildCatchupBoard({...input,andon});
  const question=model.cards.find(c=>c.runId==="four");
  assert.equal(question.statusLine,"YOUR CALL");
  assert.equal(question.action,"decide");
  assert.equal(model.cards.length,fixture.counts.unresolved);
  assert.equal(sidebarAttentionCount(input),fixture.counts.now);
  assert.equal(andon.projects.reduce((n,p)=>n+p.attentionCount,0),fixture.counts.now);
  for(const section of sections){
    const focus=focusBoard(model,new Map(),section);
    assert.equal(focus.model.cards.length,fixture.counts[section]??0);
    assert.equal(focus.counts[section],focus.model.cards.length);
  }
  for(const card of model.cards) assert.equal(markCard(new Map(),card,null).size,0);
});

test("viewer marks survive refresh, expire and resurface on revisions",()=>{
  const card={key:"a",bucket:"ready_to_check",canCheck:true,activityMs:1,revision:"first",unseen:true};
  const visible=(marks,nowMs,change={})=>focusBoard({nowMs,cards:[{...card,...change}]},marks,"now").counts.now;
  const first=markCard(new Map(),card,null);
  const second=markCard(new Map(),card,10);
  assert.equal(visible(first,11),0);
  assert.equal(visible(second,9),0);
  assert.equal(visible(second,10),1);
  assert.equal(visible(new Map(),2),1);
  for(const change of [{revision:"new head"},{watermarkId:"new turn"},{runId:"other"},
    {statusTone:"danger"},{statusLine:"failure"},{blocks:[{type:"ask"}]}]){
    assert.equal(visible(first,3,change),1);
  }
});

test("a fresh RPC cannot make an old controller snapshot writable",()=>{
  assert.equal(staleObservation(null,fixture.nowMs),true);
  assert.equal(staleObservation("invalid",fixture.nowMs),true);
  assert.equal(staleObservation("2026-12-31T23:56:59Z",fixture.nowMs),true);
  assert.equal(staleObservation("2026-12-31T23:59:00Z",fixture.nowMs),false);
});

const {applyChoice,focusSettings,openViewerCard,sourceActions,viewerState} =
  await import("../client/focus-settings.ts");
const {createCatchupStore} = await import("../client/catchup-store.ts");
const now = fixture.nowMs;
const fresh = {board:false,builder:false,queue:false,viewer:false};
const legacy = {checked:{},receipts:{},updatedAt:now};
const update = {key:"agent:demo",agentId:"demo",bucket:"ready_to_check",activityMs:now,
  statusTone:"warning",watermarkId:"turn-a",canCheck:true,unseen:true,checkedAtMs:null};
const restart = values => focusSettings.schema.parse(JSON.parse(JSON.stringify(values)));
const empty = () => focusSettings.schema.parse({});

test("device settings survive reload and restart, isolate profiles and hosts, and support both undos",()=>{
  assert.equal(focusSettings.scope,"device");
  for(const choice of ["acknowledge","snooze"]){
    const section=choice==="snooze"?"waiting":"history";
    const saved=restart(restart(applyChoice(empty(),"host",legacy,update,choice,now)));
    const first=viewerState(saved,"host",legacy);
    const model={cards:[update],nowMs:now};
    const marked=focusBoard(model,first.marks,section).model.cards[0];
    assert.equal(marked.viewerMarked,true);
    assert.equal(viewerState(saved,"other",legacy).marks.size,0);
    assert.equal(viewerState(empty(),"host",legacy).marks.size,0);
    const undone=restart(applyChoice(saved,"host",legacy,marked,"reopen",now));
    assert.equal(focusBoard(model,viewerState(undone,"host",legacy).marks,"now").counts.now,1);
    if(choice==="snooze") assert.equal(focusBoard({...model,nowMs:now+3600000},first.marks,"now").counts.now,1);
  }
});

test("upgrade preserves existing Checked, watermark and ack; Reopen only overrides this viewer's exact record",()=>{
  const input={projects:[],workspaces:[],builder:null,agents:[],nowMs:now,board:{pending:false,
    needsYou:[],projects:[],unfiled:[{stage:"review",runId:"demo",title:"Review",prs:[],movedAt:new Date(now).toISOString()}]}};
  const build=state=>buildCatchupBoard({...input,andon:buildAndonBoard(input),catchupState:state}).cards[0];
  const card=build(legacy);
  const state={...legacy,checked:{[card.key]:now},checkedAck:{[card.key]:now},watermarks:{[card.key]:card.watermarkId}};
  const before=viewerState(empty(),"host",state);
  assert.deepEqual(before.state,state);
  const checked=build(before.state);
  assert.equal(checked.bucket,"done_today");
  const reopened=restart(applyChoice(empty(),"host",state,checked,"reopen",now));
  assert.equal(build(viewerState(reopened,"host",state).state).bucket,"ready_to_check");
  assert.equal(build(viewerState(empty(),"host",state).state).bucket,"done_today");
  assert.equal(build(viewerState(reopened,"host",{...state,checkedAck:{[card.key]:now+1}}).state).bucket,"done_today");
});

test("successful Open saves locally; rejected, stale, superseded and blocked Opens only navigate",async()=>{
  const store=createCatchupStore({fetchState:async()=>legacy,checkRpc:async()=>assert.fail("host write")});
  await store.refresh();
  const writes=[];
  let snapshot={host:"host",cards:[update],marks:new Map(),errors:fresh,
    saveChoice:async(card,choice)=>writes.push([card.key,choice])};
  const open=nav=>openViewerCard(store,"demo",update,nav,()=>snapshot);
  await open(async()=>{throw Error("no navigation")});
  await open(()=>{throw Error("no navigation")});
  for(const changed of [{...update,watermarkId:"new"},{...update,blocks:[{type:"ask"}]}]){
    snapshot.cards=[update];
    await open(async()=>{snapshot.cards=[changed]});
  }
  snapshot.cards=[update];
  snapshot.errors={...fresh,viewer:true};
  let navigated=false;
  await open(()=>{navigated=true});
  assert.ok(navigated);
  assert.deepEqual(writes,[]);
  snapshot.errors=fresh;
  await open(async()=>{});
  assert.deepEqual(writes,[[update.key,"acknowledge"]]);
  store.dispose();
});

test("source outages fence dependent writes and leave cached navigation usable",()=>{
  const calls=[];
  const actions=Object.fromEntries(["onOpenAgent","onOpenTask","onOpenHistory","onOpenUrl","onRetry",
    "onDismissEscalation","onApprovePass"].map(name=>[name,()=>calls.push(name)]));
  const builder=sourceActions(actions,{...fresh,builder:true});
  assert.equal(builder.onDismissEscalation,undefined);
  assert.equal(builder.onRetry,actions.onRetry);
  assert.equal(builder.onApprovePass,actions.onApprovePass);
  assert.ok(builder.viewerWritable(update));
  const queue=sourceActions(actions,{...fresh,queue:true});
  assert.equal(queue.onApprovePass,undefined);
  assert.equal(queue.onRetry,actions.onRetry);
  const cached=sourceActions(actions,{...fresh,board:true});
  assert.equal(cached.onRetry,undefined);
  assert.equal(cached.viewerWritable({...update,key:"workstream:demo"}),false);
  for(const key of ["onOpenAgent","onOpenTask","onOpenHistory","onOpenUrl"]) cached[key]();
  assert.deepEqual(calls,["onOpenAgent","onOpenTask","onOpenHistory","onOpenUrl"]);
});

test("changes to workstream stage, attempt, head, failure and owner questions override both viewer choices",()=>{
  const card={...update,key:"workstream:demo",agentId:null,runId:"run",revision:"old"};
  for(const until of [null,now+3600000]){
    const marks=markCard(new Map(),card,until);
    for(const change of [{watermarkId:"stage:review"},{revision:"attempt:2"},{revision:"head:next"},
      {revision:"failure:changed"},{blocks:[{id:"question",type:"ask",revision:2}]}]){
      const model={cards:[{...card,...change}],nowMs:now};
      assert.equal(focusBoard(model,marks,"now").counts.now,1);
    }
  }
});

const {focusProjects,sidebarCounts} = await import("../client/focus.ts");
const {pruneChoices} = await import("../client/focus-settings.ts");
const {orderUpBoardDocument} = await import("../shared/workstreams.ts");
test("mixed API fixture counts owner actions separately from running work and viewer updates",()=>{
  const input = {projects:[],workspaces:[],nowMs:now,builder:fixture.builder,gitQueue:fixture.gitQueue,
    agents:fixture.agents.map(a=>({title:a.id,workspaceId:a.id,provider:"demo",lastActivityAt:new Date(now).toISOString(),...a})),
    board:{projects:[],unfiled:[],pending:false,needsYouCount:fixture.counts.unresolved,observed:null,
      needsYou:fixture.items.map(item=>({title:"Same title",action:"retry",issueRef:null,owner:"owner",reason:"Stopped",...item}))}};
  const andon = buildAndonBoard(input);
  const model = buildCatchupBoard({...input,andon});
  const seen = model.cards.find(c=>c.key===fixture.acknowledged);
  const marks = markCard(new Map(),seen,null);
  const focus = focusBoard(model,marks,"now");
  assert.deepEqual(focus.now,fixture.viewerCounts);
  assert.equal(focus.model.counts.needs_you,focus.now.attention);
  assert.equal(focus.model.counts.ready_to_check,focus.now.updates);
  for (const choices of [marks,new Map(),markCard(new Map(),seen,now+3600000)]) {
    const view=focusBoard(model,choices,"now");
    assert.deepEqual(sidebarCounts(input,{state:legacy,marks:choices}),view.now);
    const tiles=focusProjects(view.model,"now");
    for(const [key,count] of Object.entries(view.now)) assert.equal(tiles.reduce((n,p)=>n+p.now[key],0),count);
    for(const tile of tiles) {
      if (tile.now.running > 0) assert.match(tile.labelCounts, /\bworking\b/);
      if (tile.now.updates > 0) assert.match(tile.labelCounts, /\bready\b/);
    }
  }
  assert.deepEqual(focus.counts,fixture.sections);
  assert.equal(andon.projects.reduce((n,p)=>n+p.attentionCount,0),focus.now.attention);
  assert.equal(sidebarAttentionCount(input),focus.now.attention);
  assert.equal(focus.now.attention,fixture.counts.now+1+1);
  assert.deepEqual(focusBoard(model,new Map(),"now").now,{...fixture.viewerCounts,updates:2});
  for(const section of sections) assert.equal(focusBoard(model,marks,section).model.cards.length,fixture.sections[section]);
  assert.ok(focus.model.cards.some(c=>c.key==="agent:permission" && c.statusLine==="PERMISSION"));
  const stopped = focusBoard(model,marks,"stopped").model;
  assert.ok(stopped.cards.some(c=>c.key==="agent:error" && c.statusTone==="danger"));
  assert.ok(stopped.cards.some(c=>c.openBuilder));
  assert.ok(stopped.cards.some(c=>c.runId==="two" && c.action==="retry"));
  assert.ok(focus.model.cards.some(c=>c.action==="approve_pass"));
  input.board.needsYou[0].section="future";
  assert.equal(orderUpBoardDocument.parse(input.board).needsYou[0].section,"now");
});

test("bookkeeping timestamp changes leave a workstream acknowledged",()=>{
  const card={...update,key:"workstream:demo",agentId:null,revision:"same",watermarkId:"t:50|s:pr"};
  const marks=markCard(new Map(),card,null);
  const changed={...card,activityMs:now+5000,watermarkId:"t:55|s:pr"};
  assert.equal(focusBoard({cards:[changed],nowMs:now+5000},marks,"history").counts.history,1);
});

test("pruning needs repeated complete reads a day apart and respects other hosts and recovered cards",()=>{
  const saved=applyChoice(applyChoice(empty(),"other",legacy,update,"acknowledge",now),"host",legacy,update,"snooze",now);
  const absent=new Set(), present=new Set([update.key]);
  const first=pruneChoices(saved,"host",absent,now,true);
  assert.equal(first.entries.length,2);
  assert.equal(pruneChoices(first,"host",absent,now+86400000,false),first);
  assert.equal(pruneChoices(first,"host",absent,now+20000,true),first);
  const recovered=pruneChoices(first,"host",present,now+86400000,true);
  assert.equal(pruneChoices(recovered,"host",absent,now+172800000,true).entries.length,2);
  assert.deepEqual(pruneChoices(first,"host",absent,now+86400000,true).entries.map(r=>r.host),["other"]);
});

test("only current board and queue snapshots can supply the personal count", async () => {
  const {attentionSources} = await import("../client/focus.ts");
  const snapshot = {isError:false, dataUpdatedAt:now};
  const board = {...snapshot,data:{observed:new Date(now).toISOString(),pending:false}};
  const queue = {...snapshot,data:{git_queue:[]}};
  assert.deepEqual(attentionSources(board,queue,now),{board:false,queue:false});
  for (const change of [{isError:true},{data:undefined},{dataUpdatedAt:now-61000}]) {
    assert.equal(attentionSources({...board,...change},queue,now).board,true);
    assert.equal(attentionSources(board,{...queue,...change},now).queue,true);
  }
  assert.equal(attentionSources({...board,data:{...board.data,pending:true}},queue,now).board,true);
  assert.equal(attentionSources(board,{...queue,data:{}},now).queue,true);
});

test("legacy stops stay inspectable and cannot mask an actionable approval", async () => {
  const {sidebarRowCounts} = await import("../client/focus.ts");
  const items = Array.from({length:156},(_,i)=>({
    key:String(i),runId:String(i),stage:"needs_you",section:"now",title:"Same title",
    action:["open","queue","retry"][i%3],reason:"Stopped",issueRef:null
  }));
  const approval = {...fixture.gitQueue[0],run_id:"0"};
  const input = {projects:[],workspaces:[],agents:[],builder:null,nowMs:now,
    board:{pending:false,projects:[],unfiled:[],needsYou:[
      ...items,{...items[0],key:"q",runId:"q",action:"decide"},
      {...items[1],key:"pub",runId:"pub",stage:"ready",action:"publish"},
      {...items[2],key:"merged",runId:"merged",stage:"ready",action:"open"},
    ]},
    gitQueue:[{...approval,can_approve:false},approval,approval,{...approval,run_id:"pub"},
      {...approval,run_id:"no-head",source_head:""},{...approval,run_id:null},
      {...approval,run_id:"cancelled",state:"cancelled"}]};
  const andon = buildAndonBoard(input);
  const model = buildCatchupBoard({...input,andon});
  const focused = focusBoard(model,new Map(),"now");
  assert.deepEqual(focused.model.cards.map(c=>c.action).sort(),["approve_pass","decide","publish"]);
  const publish = focused.model.cards.find(c=>c.runId==="pub");
  assert.equal(publish.passHead, approval.source_head);
  assert.equal(publish.blocks.filter(b=>b.actionKind==="approve_pass").length,1);
  assert.ok(publish.blocks.find(b=>b.id==="pass-summary").rows.some(r=>r.value===approval.source_head));
  assert.equal(focusBoard(model,new Map(),"stopped").model.cards.length,157);
  assert.equal(andon.needsYouCount,3);
  assert.equal(sidebarRowCounts(input,{state:legacy,marks:new Map()}).attention,3);
});

test("optimistic pending choices overlay immediately, batch multiple clicks, and roll back cleanly", async () => {
  const {applyPendingChoices} = await import("../client/focus-settings.ts");
  const second = {...update, key:"agent:second", agentId:"second"};
  const pending = [
    {id: 1, card: update, choice: "acknowledge", at: now},
    {id: 2, card: second, choice: "snooze", at: now},
  ];
  const base = empty();
  const overlay = applyPendingChoices(base, "host", legacy, pending);
  const state = viewerState(overlay, "host", legacy);
  const model = {cards: [update, second], nowMs: now};
  assert.equal(focusBoard(model, state.marks, "now").counts.now, 0);
  assert.equal(focusBoard(model, state.marks, "history").counts.history, 1);
  assert.equal(focusBoard(model, state.marks, "waiting").counts.waiting, 1);
  // Clearing failed batch restores the original committed preferences cleanly.
  assert.equal(applyPendingChoices(base, "host", legacy, []), base);
});

test("coalesced startup rows split by mounted host even when both discovery requests hang", async () => {
  const {registerOrderUpRow} = await import("../client/sidebar-registration.ts");
  const {hostContributionId} = await import("../shared/host.ts");
  const {__beginRender, __flushEffects} = await import("react");
  const rows = new Set();
  const hosts = ["east", "west"];
  const opened = [];
  const pending = Promise.withResolvers();
  const stops = hosts.map(id => registerOrderUpRow({
    rpc: () => pending.promise,
    paseo: {hosts:{list:() => pending.promise}},
    addSidebarHeaderItem(item) {
      const registration = {...item, host:{id, label:id}, openScreen:() => opened.push(id)};
      rows.add(registration);
      return () => rows.delete(registration);
    },
  }, props => props.openScreen()));
  const visible = () => [...new Map([...rows].map(row => [row.id, row])).values()];
  assert.equal(visible().length, 1);
  for (let i = 0; i < hosts.length; i++) {
    const shared = visible().find(item => item.id === "order-up");
    __beginRender([]);
    shared.Component(shared);
    __flushEffects();
  }
  pending.resolve({serverId:"late"});
  await new Promise(setImmediate);
  assert.equal(rows.size, 2);
  for (const id of hosts) {
    const row = visible().find(item => item.id === hostContributionId("order-up", id));
    assert.equal(row.title, "order up · " + id);
    row.Component(row);
  }
  assert.deepEqual(opened, hosts);
  stops.forEach(stop => stop());
  assert.equal(rows.size, 0);
});

test("sidebar shows Now counts per viewer and suppresses partial totals until recovery", async () => {
  const {sidebarNowLabel} = await import("../client/plugin-views.ts");
  const {result} = await import("../shared/contracts.ts");
  const snapshot = data => ({data, dataUpdatedAt:now, isError:false, isPending:false});
  const board = snapshot({projects:[],unfiled:[],needsYou:[],pending:false,observed:new Date(now).toISOString()});
  const queue = snapshot(result.parse({git_queue:[
    {...fixture.gitQueue[1], run_id:null, state:"merged"},
    fixture.gitQueue[0],
  ]}));
  const agent = {id:"done",workspaceId:"ws",provider:"demo",title:"Done",status:"idle",
    lastActivityAt:new Date(now).toISOString(),requiresAttention:true,attentionReason:"finished"};
  const agents = [agent, {...agent,id:"worker",isRunWorker:true,runId:"one"},
    {...agent,id:"active",requiresAttention:false,status:"running",attentionReason:null}];
  const entities = {projects:[],workspaces:[],agents};
  const builder = {data:{...fixture.builder,coding:6,running:3,waiting:2},isLoading:false,isError:false};
  const state = snapshot(legacy);
  const settings = {status:"ready",values:empty()};
  const read = overrides => sidebarNowLabel("east", {
    board, queue, builder, settings, state, entities, hostId:"east", nowMs:now, ...overrides,
  });
  const live = "order up · east · 1 needs attention · 1 working · 1 ready";
  assert.equal(read(), live);
  const input = {...entities,board:board.data,builder:builder.data,gitQueue:queue.data.git_queue,nowMs:now};
  const card = buildCatchupBoard({...input,andon:buildAndonBoard(input)}).cards.find(c=>c.key==="agent:done");
  const seen = host => ({...settings,values:applyChoice(empty(),host,legacy,card,"acknowledge",now)});
  assert.equal(read({settings:seen("east")}), "order up · east · 1 needs attention · 1 working");
  assert.equal(read({settings:seen("west")}), live);
  for (const [change,reason] of [
    [{board:{...board,isPending:true}}, "syncing"],
    [{board:snapshot(undefined)}, "board unavailable"],
    [{board:{...board,isPending:true},queue:{...queue,isError:true}}, "queue unavailable"],
    [{builder:{...builder,data:undefined,isLoading:true},board:{...board,isError:true}}, "board unavailable"],
    [{builder:{...builder,data:undefined,liveStream:true}}, "syncing"],
    [{builder:{...builder,data:{reachable:false}}}, "builder unavailable"],
    [{board:snapshot({...board.data,pending:true})}, "board unavailable"],
    [{board:snapshot({...board.data,observed:new Date(now-181000).toISOString()})}, "board unavailable"],
    [{queue:{...queue,isError:true}}, "queue unavailable"],
    [{queue:snapshot({})}, "queue unavailable"],
    [{queue:{...queue,dataUpdatedAt:now-61000}}, "queue unavailable"],
    [{state:{...state,isError:true}}, "updates unavailable"],
    [{state:{...state,dataUpdatedAt:now-61000}}, "updates unavailable"],
    [{settings:{status:"invalid"}}, "updates unavailable"],
    [{builder:{...builder,isError:true}}, "builder unavailable"],
  ]) assert.equal(read(change), "order up · east · " + reason);
  assert.equal(read(), live);
});
