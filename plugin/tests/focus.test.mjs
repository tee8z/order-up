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
