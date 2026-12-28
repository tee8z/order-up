import assert from "node:assert/strict";
import test from "node:test";
import {register} from "node:module";
import fixture from "./fixtures/focus.json" with {type:"json"};
register("./tsx-test-loader.mjs", import.meta.url);
const {focusBoard,markCard,sections,staleObservation} = await import("../client/focus.ts");
const {buildAndonBoard,sidebarAttentionCount} = await import("../client/andon-view.ts");
const {buildCatchupBoard} = await import("../client/catchup-view.ts");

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
