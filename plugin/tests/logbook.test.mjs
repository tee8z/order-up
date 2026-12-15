import assert from "node:assert/strict";
import test from "node:test";
import {logbookSummary} from "../client/logbook.ts";

const timing=(state,attempts=[])=>({state,elapsed:1228,attempts});
const run=(run,attempt,state,end=null)=>({ref:"ITEM-1",run,attempt,state,end});

test("a reopened job cannot inherit a completed duration",()=>{
  const result=logbookSummary(timing("done"),"active","ITEM-1","checking");
  assert.equal(result.signal[1],"Checking");
  assert.equal(result.elapsed,null);
  assert.equal(result.mismatch,true);
  assert.equal(logbookSummary(timing("active"),"done").elapsed,null);
  assert.equal(logbookSummary(timing("done"),"completed").elapsed,1228);
});

test("current holds and discussion take precedence over work in progress",()=>{
  for(const [status,label] of [["needs_call","Your call"],["discussing","In discussion"],["blocked","Waiting"]]) {
    assert.equal(logbookSummary(timing("active"),status,"ITEM-1","coding").signal[1],label);
  }
  for(const stage of ["ready","publication_attention","needs_you","failed","interrupted"]) {
    assert.equal(logbookSummary(timing("active"),"active","ITEM-1",stage).signal[1],"Your call");
  }
  assert.equal(logbookSummary(timing("done"),"done","ITEM-1","ready").signal[1],"Done");
});

test("a job stage belongs to the current attempt and a specific issue",()=>{
  const measured=timing("active",[run("a",1,"coding"),run("a",2,"checking")]);
  assert.equal(logbookSummary(measured,"active","ITEM-1").signal[1],"Checking");
  assert.equal(logbookSummary(measured,"active","ITEM-2").signal[1],"Underway");
  assert.equal(logbookSummary(measured,"active").signal[1],"Underway");
  assert.equal(logbookSummary(measured,"active","ITEM-1","merged").signal[1],"Underway");
  assert.equal(logbookSummary(timing("cancelled")).signal[1],"Cancelled");
  assert.equal(logbookSummary(timing("unrecognized")).signal[1],"Unknown");
});
