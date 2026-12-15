import type { DecisionNode } from "../shared/decisions";

// Keep each connected workstream together. Only explicit tracker dependencies draw lines.
export function layoutGraph(nodes: DecisionNode[]) {
  const byKey=new Map(nodes.map(n=>[n.key,n]));
  const neighbours=new Map(nodes.map(n=>[n.key,new Set<string>()]));
  for (const n of nodes) for (const p of n.requires) if (byKey.has(p)) {
    neighbours.get(p)!.add(n.key);
    neighbours.get(n.key)!.add(p);
  }
  const seen=new Set<string>();
  const groups=[];
  for (const n of nodes) {
    if (seen.has(n.key)) continue;
    const stack=[n.key], members=new Set<string>();
    while (stack.length) {
      const key=stack.pop()!;
      if (seen.has(key)) continue;
      seen.add(key); members.add(key);
      for (const other of neighbours.get(key)!) stack.push(other);
    }
    const sorted:DecisionNode[]=[];
    const left=new Set(members);
    while (left.size) {
      const available=Array.from(left).filter(k=>byKey.get(k)!.requires.every(p=>!left.has(p)));
      if (!available.length) break;
      for (const key of available) { sorted.push(byKey.get(key)!); left.delete(key); }
    }
    const cyclic=left.size>0;
    for (const key of left) sorted.push(byKey.get(key)!);
    const positions=new Map(sorted.map((r,i)=>[r.key,i]));
    const tracks:number[]=[];
    const edges:{from:number;to:number;lane:number}[]=[];
    if (!cyclic) for (const [to,row] of sorted.entries()) for (const key of row.requires) {
      const from=positions.get(key);
      if (from===undefined) continue;
      let lane=tracks.findIndex(end=>end<from);
      if (lane<0) lane=tracks.length;
      tracks[lane]=to;
      edges.push({from,to,lane});
    }
    groups.push({nodes:sorted,edges,lanes:tracks.length,cyclic});
  }
  return groups;
}
