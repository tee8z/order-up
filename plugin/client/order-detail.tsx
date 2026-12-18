import {useState, type ReactNode} from "react";
import {Pressable, Text, TextInput, View} from "react-native";
import {useRpc, type PluginScreenProps} from "@getpaseo/plugin/client";
import {useMutation, useQuery, useQueryClient} from "@tanstack/react-query";
import {orderChangeInput, orderChangeRpc, orderDetailRpc, type OrderChange, type OrderChangeResult, type OrderDetail,
  type OrderStation} from "../shared/orders";
import {actorName, amendmentSymbol, canMove, confirmation, decisionOptions, moveSlot, originMark, plainError,
  refusalText, reorderSlots, softRuleText, stationStatus, when, type Change, type Signal, type Slot} from "./order-view";

type Colors = PluginScreenProps["theme"]["colors"];

function tone(signal:Pick<Signal, "tone">, c:Colors):string {
  return signal.tone === "attention" ? c.statusWarning : signal.tone === "accent" ? c.accent : c.foregroundMuted;
}

function Button({label, press, c, tone: kind, disabled, a11y}:{label:string; press:()=>void; c:Colors;
    tone?:"attention"|"quiet"; disabled?:boolean; a11y?:string}) {
  return <Pressable accessibilityRole="button" accessibilityLabel={a11y ?? label} accessibilityState={{disabled:!!disabled}}
    disabled={disabled} onPress={press}
    style={({pressed}) => ({alignSelf:"flex-start", justifyContent:"center", minHeight:44, minWidth:44, paddingHorizontal:12,
      borderRadius:8, marginRight:8, marginTop:6, opacity:disabled ? 0.5 : pressed ? 0.72 : 1,
      backgroundColor:kind === "attention" ? c.statusWarning : kind === "quiet" ? "transparent" : c.surface2,
      borderWidth:kind === "quiet" ? 1 : 0, borderColor:c.border})}>
    <Text style={{color:kind === "attention" ? c.accentForeground : c.foreground, fontWeight:"600"}}>{label}</Text>
  </Pressable>;
}

// One choice among a few, as a row of 44 px chips with a mark on the chosen one.
function Choice<T extends string>({label, options, value, choose, c}:{label:string;
    options:readonly {value:T; label:string}[]; value:T|null; choose:(value:T)=>void; c:Colors}) {
  return <View style={{marginTop:6}}>
    <Text style={{color:c.foreground, fontWeight:"600"}}>{label}</Text>
    <View accessibilityRole="radiogroup" accessibilityLabel={label} style={{flexDirection:"row", flexWrap:"wrap"}}>
      {options.map(option => {
        const selected = option.value === value;
        return <Pressable key={option.value} accessibilityRole="radio" accessibilityState={{selected, checked:selected}}
          accessibilityLabel={label + ": " + option.label} onPress={() => choose(option.value)}
          style={({pressed}) => ({minHeight:44, minWidth:44, justifyContent:"center", paddingHorizontal:12, borderRadius:22,
            marginRight:8, marginTop:6, borderWidth:1, borderColor:selected ? c.foregroundMuted : c.surface2,
            backgroundColor:selected ? c.surface2 : "transparent", opacity:pressed ? 0.72 : 1})}>
          <Text style={{color:c.foreground, fontWeight:selected ? "700" : "400"}}>
            {(selected ? "● " : "○ ") + option.label}</Text>
        </Pressable>;
      })}
    </View>
  </View>;
}

function Field({label, value, set, c, multiline, placeholder, max}:{label:string; value:string; set:(value:string)=>void;
    c:Colors; multiline?:boolean; placeholder?:string; max:number}) {
  return <View style={{marginTop:8}}>
    <Text style={{color:c.foreground, fontWeight:"600"}}>{label}</Text>
    <TextInput accessibilityLabel={label} value={value} onChangeText={set} placeholder={placeholder}
      placeholderTextColor={c.foregroundMuted} multiline={multiline} maxLength={max}
      style={{color:c.foreground, padding:12, minHeight:multiline ? 88 : 44, borderWidth:1, borderColor:c.border,
        borderRadius:8, marginTop:4, textAlignVertical:multiline ? "top" : "center"}}/>
  </View>;
}

// The form a person opened, and the route revision they saw when they opened it. A change
// is based on that revision; if the route moved since, the desk refuses it. An answer to an
// offer also keeps the version it answers, so a newer offer arriving with a refresh cannot
// change what an open form sends.
type Form = {change:Change; rev:number; station?:string; version?:number};

const TITLES:Record<Change, string> = {record:"Record evidence", add:"Add a station", skip:"Skip a station",
  reorder:"Reorder the stations ahead", change_kind:"Change kind", split:"Split off an order",
  abandon_split:"Abandon the split", retry_split:"Retry the split", accept_version:"Accept the newer route",
  decline_version:"Decline the newer route"};
const VERBS:Record<Change, string> = {record:"Record evidence", add:"Add station", skip:"Skip station",
  reorder:"Save new order", change_kind:"Change kind", split:"Split", abandon_split:"Abandon split",
  retry_split:"Retry split", accept_version:"Accept", decline_version:"Decline"};

function ChangeForm({form, detail, c, busy, submit, cancel}:{form:Form; detail:OrderDetail; c:Colors; busy:boolean;
    submit:(change:OrderChange)=>void; cancel:()=>void}) {
  const station = detail.stations.find(item => item.key === form.station);
  const [reason, setReason] = useState("");
  const [evidence, setEvidence] = useState("");
  const [options, setOptions] = useState("");
  const [choice, setChoice] = useState<string|null>(null);
  const [name, setName] = useState("");
  const [type, setType] = useState<"record"|"decision">("record");
  const [decider, setDecider] = useState<"owner"|"agent">("owner");
  // A station goes in at the order's place or after it. One put before the place would be
  // passed at once and recorded as passed without evidence.
  const place = detail.stations.findIndex(item => item.key === detail.current);
  const open = detail.stations.findIndex(item => item.status !== "done" && item.status !== "skipped");
  const afterChoices = detail.stations.slice(place >= 0 ? place : Math.max(0, (open >= 0 ? open : detail.stations.length) - 1));
  const [after, setAfter] = useState<string|null>(detail.current ?? afterChoices.at(-1)?.key ?? null);
  const [kind, setKind] = useState<string|null>(null);
  const [title, setTitle] = useState("");
  const [description, setDescription] = useState("");
  const [slots, setSlots] = useState<Slot[]>(() => reorderSlots(detail.stations));
  const [reviewing, setReviewing] = useState(false);
  const base = {orderId:detail.order.id, expectedRev:form.rev, reason:reason.trim()};
  const {choices, problem:optionsProblem} = decisionOptions(options);
  const kindName = detail.kinds.find(item => item.kind === kind)?.name ?? kind ?? "";
  const offer = detail.offer;
  // The split a retry or an abandon answers: the one at the revision the form is based on.
  const receipt = detail.splits.find(split => split.rev === form.rev);
  let request:OrderChange|null = null;
  let ready = reason.trim().length > 0;
  switch (form.change) {
    case "record":
      if (station?.type === "decision") {
        ready &&= !optionsProblem && choice !== null && choices.includes(choice);
        request = {action:"record", ...base, station:form.station!, options:choices, choice:choice ?? "",
          ...(evidence.trim() ? {evidence} : {})};
      } else {
        request = {action:"record", ...base, station:form.station!, ...(evidence.trim() ? {evidence} : {})};
      }
      break;
    case "add":
      ready &&= name.trim().length > 0 && after !== null;
      request = {action:"add", ...base, after:after ?? "", name, type, decider};
      break;
    case "skip":
      request = {action:"skip", ...base, stations:[form.station!]};
      break;
    case "reorder":
      ready &&= slots.some((slot, index) => slot.key !== reorderSlots(detail.stations)[index]?.key);
      request = {action:"reorder", ...base, stations:slots.map(slot => slot.key)};
      break;
    case "change_kind":
      ready &&= kind !== null;
      request = {action:"change_kind", ...base, kind:kind ?? ""};
      break;
    case "split":
      ready &&= kind !== null && title.trim().length > 0;
      request = {action:"split", ...base, kind:kind ?? "", title, ...(description.trim() ? {description} : {})};
      break;
    case "abandon_split":
    case "retry_split":
      request = {action:form.change, ...base};
      break;
    case "accept_version":
    case "decline_version":
      ready &&= form.version !== undefined;
      request = {action:form.change, ...base, version:form.version ?? 0};
      break;
  }
  // The schema the server applies, checked here first, so a person never meets a raw
  // schema error. The fields' own limits keep this from happening; this is the backstop.
  const checked = request ? orderChangeInput.safeParse(request) : null;
  const invalid = ready && !!checked && !checked.success;
  ready &&= !!checked?.success;
  const effect = confirmation(form.change, {station:station?.name, pipeline:station?.pipeline,
    kind:form.change === "retry_split" ? receipt?.kindName ?? "" : kindName, title:receipt?.title ?? undefined,
    project:detail.order.issues[0]?.identifier.split("-")[0], issue:receipt?.issue ?? null,
    rejected:receipt?.status === "rejected", version:form.version, fromVersion:offer?.fromVersion});
  const title_ = TITLES[form.change] + (station ? ": " + station.name : "");
  return <View accessibilityLabel={title_} style={{marginTop:10, padding:12, borderRadius:10, borderWidth:1,
      borderColor:c.foregroundMuted, backgroundColor:c.surface0}}>
    <Text accessibilityRole="header" style={{color:c.foreground, fontSize:16, fontWeight:"700"}}>{title_}</Text>
    <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:2}}>
      Based on route revision {form.rev}. If the route changes first, nothing is written and you are told.</Text>
    {!reviewing && <>
      {form.change === "record" && station?.type === "decision" && <>
        <Field label="Options considered (one per line)" value={options} set={value => {setOptions(value); setChoice(null);}}
          c={c} multiline max={2400}/>
        {!!optionsProblem && !!options.trim() && <Text accessibilityRole="alert"
          style={{color:c.statusWarning, marginTop:4}}>■ {optionsProblem}</Text>}
        {!optionsProblem && <Choice label="Choice" c={c} value={choice} choose={setChoice}
          options={choices.map(item => ({value:item, label:item}))}/>}
      </>}
      {form.change === "record" &&
        <Field label={station?.type === "decision" ? "Notes (optional)" : "Evidence"} value={evidence} set={setEvidence}
          c={c} multiline max={4000} placeholder="What shows this station is finished: a link, a command and its output"/>}
      {form.change === "add" && <>
        <Field label="Station name" value={name} set={setName} c={c} max={80} placeholder="For example: Tell support"/>
        <Choice label="Kind of station" c={c} value={type} choose={setType}
          options={[{value:"record", label:"Record"}, {value:"decision", label:"Decision"}]}/>
        <Choice label="Decided by" c={c} value={decider} choose={setDecider}
          options={[{value:"owner", label:"You (owner)"}, {value:"agent", label:"An agent"}]}/>
        <Choice label="After" c={c} value={after} choose={setAfter}
          options={afterChoices.map(item => ({value:item.key, label:item.name}))}/>
      </>}
      {form.change === "reorder" && <View style={{marginTop:6}}>
        <Text style={{color:c.foregroundMuted, fontSize:12}}>
          Pipeline stations keep their places (▪ fixed). Move the others around them.</Text>
        {slots.map((slot, index) => <View key={slot.key} style={{flexDirection:"row", alignItems:"center", flexWrap:"wrap"}}>
          <Text style={{color:c.foreground, flex:1, minWidth:120}}>{index + 1}. {slot.fixed ? "▪ " : ""}{slot.name}</Text>
          {!slot.fixed && <>
            <Button label="↑" a11y={"Move " + slot.name + " up"} c={c} tone="quiet" disabled={!canMove(slots, index, -1)}
              press={() => setSlots(moveSlot(slots, index, -1))}/>
            <Button label="↓" a11y={"Move " + slot.name + " down"} c={c} tone="quiet" disabled={!canMove(slots, index, 1)}
              press={() => setSlots(moveSlot(slots, index, 1))}/>
          </>}
        </View>)}
      </View>}
      {(form.change === "change_kind" || form.change === "split") &&
        <Choice label={form.change === "split" ? "Kind of the new order" : "New kind"} c={c} value={kind} choose={setKind}
          options={(form.change === "split" ? [{kind:detail.order.kind, name:detail.order.kindName, version:0},
            ...detail.kinds] : detail.kinds).map(item => ({value:item.kind, label:item.name}))}/>}
      {form.change === "split" && <>
        <Field label="Title of the new order" value={title} set={setTitle} c={c} max={200}/>
        <Field label="Description (optional)" value={description} set={setDescription} c={c} multiline max={4000}/>
      </>}
      {(form.change === "accept_version" || form.change === "decline_version") && <>
        <Text style={{color:c.foreground, marginTop:6}}>↻ Answers {detail.order.kindName} version {form.version}
          {offer && offer.toVersion === form.version && offer.summary ? " · " + offer.summary : ""}</Text>
        {offer?.toVersion !== form.version && <Text accessibilityRole="alert" style={{color:c.statusWarning, marginTop:4}}>
          ! {offer ? "Version " + offer.toVersion + " is offered now." : "No version is offered now."} This form still
          answers version {form.version}, and order up will refuse it. Cancel and open the new offer.</Text>}
      </>}
      {(form.change === "retry_split" || form.change === "abandon_split") && receipt &&
        <Text style={{color:c.foreground, marginTop:6}}>↗ {receipt.kindName ?? receipt.kind} “{receipt.title}”
          · asked at revision {receipt.rev} · {receipt.status}{receipt.issue ? " · " + receipt.issue : ""}</Text>}
      <Field label="Reason (required, recorded with the change)" value={reason} set={setReason} c={c} multiline max={2000}/>
      {invalid && <Text accessibilityRole="alert" style={{color:c.statusWarning, marginTop:4}}>
        ■ This change cannot be sent as it is. Check the fields above.</Text>}
    </>}
    {reviewing && effect && <View accessibilityRole="alert" style={{marginTop:8}}>
      <Text style={{color:c.statusWarning, fontWeight:"700"}}>! Check the effect before you confirm</Text>
      <Text style={{color:c.foreground, marginTop:4}}>{effect}</Text>
      <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:4}}>Reason: {reason.trim()}</Text>
    </View>}
    <View style={{flexDirection:"row", flexWrap:"wrap", marginTop:4}}>
      {effect && !reviewing
        ? <Button label={"Review: " + VERBS[form.change]} c={c} disabled={!ready || busy} press={() => setReviewing(true)}/>
        : <Button label={busy ? "Saving…" : (effect ? "Confirm: " : "") + VERBS[form.change]} c={c}
            tone={effect ? "attention" : undefined} disabled={!ready || busy || !request}
            press={() => { if (request) submit(request); }}/>}
      {reviewing && <Button label="Back" c={c} tone="quiet" press={() => setReviewing(false)}/>}
      <Button label="Cancel" c={c} tone="quiet" press={cancel}/>
    </View>
  </View>;
}

function Section({title, note, c, children}:{title:string; note?:string; c:Colors; children:ReactNode}) {
  return <View style={{backgroundColor:c.surface1, borderRadius:12, padding:14, marginTop:12}}>
    <Text accessibilityRole="header" style={{color:c.foreground, fontSize:16, fontWeight:"700"}}>{title}</Text>
    {!!note && <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:2}}>{note}</Text>}
    {children}
  </View>;
}

// One station of the actual route, with what it holds and what can be done at it.
function ActualCell({item, c, open, locked}:{item:OrderStation; c:Colors; open:(change:Change, station:string)=>void;
    locked:boolean}) {
  const signal = stationStatus(item);
  const origin = originMark(item.origin);
  const missing = [...item.missing.needs, ...item.missing.expects.filter(name => !item.missing.needs.includes(name))];
  return <View>
    <Text style={{color:c.foreground, fontWeight:"600"}}>{item.name}</Text>
    <Text style={{color:tone(signal, c), fontSize:13}}>{signal.symbol} {signal.word}
      {item.status === "stopped" && item.reason ? ": " + item.reason : ""}
      {(item.status === "active" || item.status === "stopped") && item.entered ? " · since " + when(item.entered) : ""}</Text>
    {!!origin && <Text style={{color:c.accent, fontSize:12}}>{origin}</Text>}
    {item.status === "skipped" && !item.derived && !!item.reason &&
      <Text style={{color:c.foregroundMuted, fontSize:12}}>Reason: {item.reason}</Text>}
    {!!missing.length && <Text style={{color:c.statusWarning, fontSize:12}}>? Missing input: {missing.join(", ")}</Text>}
    {item.evidence.filter(row => row.entry === "produced" || row.entry === "note").map((row, index) =>
      <Text key={`${row.entry}:${row.at}:${index}`} style={{color:c.foregroundMuted, fontSize:12}}>
        {row.entry === "produced" ? "✓ Evidence" : "· Note"} by {actorName(row.actor)} · {when(row.at)}: {row.reason}
        {typeof row.payload.evidence === "string" ? " · " + row.payload.evidence : ""}
        {typeof row.payload.choice === "string" ? " · chose " + row.payload.choice : ""}</Text>)}
    <View style={{flexDirection:"row", flexWrap:"wrap"}}>
      {item.record?.allowed && !locked && <Button label="Record evidence" a11y={"Record evidence for " + item.name}
        c={c} press={() => open("record", item.key)}/>}
      {item.skip?.allowed && !locked && <Button label="Skip…" a11y={"Skip " + item.name} c={c} tone="quiet"
        press={() => open("skip", item.key)}/>}
    </View>
    {item.record && !item.record.allowed && !!item.record.why &&
      <Text style={{color:c.foregroundMuted, fontSize:12}}>{item.record.why}</Text>}
  </View>;
}

export function OrderDetailView({runId, host, compact = false, c, back}:{runId:string; host:PluginScreenProps["host"]; compact?:boolean; c:Colors;
    back:()=>void}) {
  const read = useRpc(orderDetailRpc);
  const ask = useRpc(orderChangeRpc);
  const cache = useQueryClient();
  const key = ["order.detail", host.id, runId];
  const shown = useQuery({queryKey:key, queryFn:() => read({runId}),
    // Faster while a split waits on the tracker, so its receipt follows the background work.
    refetchInterval:query => query.state.data?.pendingSplit?.state === "asking" ? 3000 : 15000});
  const [form, setForm] = useState<Form|null>(null);
  const [result, setResult] = useState<OrderChangeResult|null>(null);
  const [reloaded, setReloaded] = useState<number|null>(null);
  const detail = shown.data;
  // Never retried: a refusal is shown, and the person decides what to do next.
  const change = useMutation({mutationFn:(input:OrderChange) => ask(input), retry:false,
    onSuccess:outcome => {
      setResult(outcome);
      setReloaded(null);
      // A refusal leaves the screen as the person saw it: they reload when they choose to.
      if (outcome.outcome === "refused") return;
      setForm(null);
      void cache.invalidateQueries({queryKey:key});
      void cache.invalidateQueries({queryKey:["order-up.flow", host.id]});
    },
    onError:(error:Error) => setResult({outcome:"refused", message:plainError(error.message), moved:false})});
  const reload = async () => {
    const fresh = await shown.refetch();
    const rev = fresh.data?.order.routeRev;
    // An open form is based on the revision now shown; the person submits it again or not.
    if (rev !== undefined) { setForm(current => current && {...current, rev}); setReloaded(rev); }
    setResult(null);
  };
  const open = (kind:Change, station?:string) => {
    if (!detail) return;
    const version = kind === "accept_version" || kind === "decline_version" ? detail.offer?.toVersion : undefined;
    setForm({change:kind, rev:detail.order.routeRev, station, version});
    setResult(null);
    setReloaded(null);
  };
  const head = <Button label="← Flow map" a11y="Back to the flow map" c={c} press={back}/>;
  if (shown.error) {
    return <View>{head}<View style={{backgroundColor:c.surface1, borderRadius:12, padding:14, marginTop:8}}>
      <Text accessibilityRole="alert" style={{color:c.foreground}}>{(shown.error as Error).message}</Text>
      <Button label="Reload order" c={c} press={() => {void shown.refetch();}}/></View></View>;
  }
  if (!detail) return <View>{head}<Text style={{color:c.foregroundMuted, marginTop:8}}>Reading the order…</Text></View>;
  const order = detail.order;
  const issue = order.issues.find(item => item.role === "primary")?.identifier ?? null;
  const byKey = new Map(detail.stations.map(item => [item.key, item]));
  const here = detail.current ? byKey.get(detail.current) : undefined;
  const pending = detail.pendingSplit;
  const asking = pending?.state === "asking";
  // The split at the current revision that waits or that the tracker refused.
  const open_ = detail.splits.find(split => split.retry || split.abandon);
  const isOpen = order.state === "open";
  // A waiting split, or one asking now, holds every other change.
  const locked = !isOpen || !!detail.held || asking || change.isPending;
  const formHere = (station?:string) => form && form.station === station
    // Keyed without the revision: a reload re-bases the form and keeps what the person typed.
    ? <ChangeForm key={form.change + ":" + (form.station ?? "")} form={form} detail={detail} c={c}
        busy={change.isPending} submit={input => change.mutate(input)} cancel={() => setForm(null)}/> : null;
  const refusal = result?.outcome === "refused" ? refusalText(result) : null;
  return <View>
    {head}
    <View style={{backgroundColor:c.surface1, borderRadius:12, padding:14, marginTop:8}}>
      <Text accessibilityRole="header" style={{color:c.foreground, fontSize:18, fontWeight:"700"}}>
        <Text style={{color:c.foregroundMuted}}>{[order.kindName, issue].filter(Boolean).join(" · ")} · </Text>
        {order.title}</Text>
      <Text style={{color:c.foregroundMuted, fontSize:13, marginTop:4}}>
        {isOpen ? "Open" : order.state === "done" ? "✓ Done" : order.state} · route revision {order.routeRev}
        {" · "}{order.kindName} v{order.kindVersion}
        {detail.run ? " · run attempt " + detail.run.attempt + ", " + detail.run.stage.replace(/_/g, " ") : " · no run yet"}</Text>
      {here && <Text style={{color:tone(stationStatus(here), c), marginTop:4}}>
        {stationStatus(here).symbol} At {here.name} · {stationStatus(here).word}
        {here.entered ? " · since " + when(here.entered) : ""}</Text>}
      {!isOpen && <Text style={{color:c.foregroundMuted, marginTop:4}}>This order is finished; its route no longer changes.</Text>}
    </View>

    {result && result.outcome !== "refused" && <Text accessibilityRole="alert" style={{color:c.foreground, marginTop:10}}>
      {result.outcome === "pending" ? "… " : "✓ "}{result.message}</Text>}
    {refusal && <View accessibilityRole="alert" style={{marginTop:10, padding:12, borderRadius:10, borderWidth:1,
        borderColor:c.statusWarning}}>
      <Text style={{color:c.statusWarning, fontWeight:"700"}}>{refusal.title}</Text>
      <Text style={{color:c.foreground, marginTop:4}}>{refusal.body}</Text>
      <Button label="Reload order" a11y="Reload the order" c={c} tone="attention" press={() => {void reload();}}/>
    </View>}
    {reloaded !== null && <Text accessibilityRole="alert" style={{color:c.foreground, marginTop:10}}>
      ↻ Reloaded. The route is at revision {reloaded}. Read it, then submit again or cancel.</Text>}

    {(pending || open_) && <Section title="↗ Split" c={c}
        note="A split asks the tracker for an issue. It runs in the background; this screen never waits for it.">
      {pending && <Text accessibilityRole="alert" style={{color:pending.state === "refused" ? c.statusWarning : c.foreground,
          marginTop:6}}>
        {pending.state === "asking" ? "… Asking the tracker for “" + pending.title + "” since " + when(pending.started)
          : pending.state === "done" ? "✓ " + (pending.message ?? "Split made.")
          : "■ The split did not finish: " + (pending.message ?? "")}</Text>}
      {/* What the store's receipt says, and the way out from it: Retry with its stored
          details, or Abandon. Both read the receipt, so they work after a restart. */}
      {open_ && <View style={{marginTop:6}}>
        <Text style={{color:open_.status === "rejected" ? c.statusWarning : c.foreground}}>
          {open_.status === "rejected" ? "■ Refused by the tracker: " : "▽ Waiting for its tracker issue: "}
          {open_.kindName ?? open_.kind} “{open_.title}” · asked at revision {open_.rev}
          {open_.issue ? " · " + open_.issue : ""}</Text>
        {!!open_.advice && <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:2}}>{open_.advice}</Text>}
        {!!detail.held && <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:2}}>
          Other changes to this order wait until the split is finished or abandoned.</Text>}
        {!asking && <View style={{flexDirection:"row", flexWrap:"wrap"}}>
          {open_.retry && <Button label="Retry split…" a11y={"Retry the split " + (open_.title ?? "")} c={c}
            disabled={change.isPending} press={() => open("retry_split")}/>}
          {open_.abandon && <Button label="Abandon split…" a11y={"Abandon the split " + (open_.title ?? "")} c={c}
            tone="quiet" disabled={change.isPending} press={() => open("abandon_split")}/>}
        </View>}
      </View>}
      {(form?.change === "abandon_split" || form?.change === "retry_split") && formHere(undefined)}
    </Section>}

    {detail.offer && isOpen && <Section title={"↻ Route v" + detail.offer.toVersion + " available"} c={c}
        note={detail.order.kindName + " v" + detail.offer.fromVersion + " → v" + detail.offer.toVersion +
          ". Only stations ahead change; done and skipped stations keep their evidence."}>
      <Text style={{color:c.foreground, marginTop:6}}>{detail.offer.summary ?? ""}</Text>
      {!!detail.offer.blocked && <Text style={{color:c.statusWarning, marginTop:4}}>■ Cannot be accepted now: {detail.offer.blocked}</Text>}
      {detail.offer.stations?.filter(item => item.origin === "version").map(item =>
        <Text key={item.key} style={{color:c.foregroundMuted, fontSize:12}}>
          {item.status === "skipped" ? "↷ " : "+ "}{item.name}{item.status === "skipped" ? " (added as skipped)" : " (new ahead)"}</Text>)}
      <View style={{flexDirection:"row", flexWrap:"wrap"}}>
        <Button label="Accept…" a11y={"Accept route version " + detail.offer.toVersion} c={c}
          disabled={locked || !!detail.offer.blocked} press={() => open("accept_version")}/>
        <Button label="Decline…" a11y={"Decline route version " + detail.offer.toVersion} c={c} tone="quiet"
          disabled={locked} press={() => open("decline_version")}/>
      </View>
      {(form?.change === "accept_version" || form?.change === "decline_version") && formHere(undefined)}
    </Section>}

    <Section title="Route: planned beside actual" c={c}
        note={"Planned: " + detail.planned.name + " v" + detail.planned.version + ", revision 1. Actual: revision " +
          order.routeRev + "."}>
      {!compact && <View style={{flexDirection:"row", marginTop:8, borderBottomWidth:1, borderBottomColor:c.surface2, paddingBottom:4}}>
        <Text style={{color:c.foregroundMuted, fontSize:12, width:"36%"}}>Planned</Text>
        <Text style={{color:c.foregroundMuted, fontSize:12, flex:1}}>Actual</Text>
      </View>}
      {detail.rows.map((row, index) => {
        const item = row.actual ? byKey.get(row.actual) : undefined;
        const renamed = row.planned && item && row.planned.name !== item.name;
        return <View key={(row.actual ?? "") + ":" + (row.planned?.key ?? "") + ":" + index}
            style={{paddingVertical:8, borderBottomWidth:1, borderBottomColor:c.surface2}}>
          <View style={{flexDirection:compact ? "column" : "row"}}>
            <View style={{width:compact ? "100%" : "36%", paddingRight:compact ? 0 : 8, marginBottom:compact ? 4 : 0}}>
              {compact && <Text style={{color:c.foregroundMuted, fontSize:11, fontWeight:"700"}}>PLANNED</Text>}
              {row.planned
                ? <Text style={{color:c.foregroundMuted}}>{row.planned.name}{renamed ? " (now " + item!.name + ")" : ""}</Text>
                : <Text style={{color:c.foregroundMuted, fontSize:12}}>— not planned</Text>}
            </View>
            <View style={{flex:1}}>
              {compact && <Text style={{color:c.foregroundMuted, fontSize:11, fontWeight:"700", marginBottom:2}}>ACTUAL</Text>}
              {item ? <ActualCell item={item} c={c} open={open} locked={locked}/>
                : <Text style={{color:c.foregroundMuted}}>— no longer on the route</Text>}
            </View>
          </View>
          {item && formHere(item.key)}
        </View>;
      })}
    </Section>

    {isOpen && <Section title="Change this order" c={c}
        note="Each change needs your reason and is recorded as yours, with the time.">
      {!!detail.held && <Text style={{color:c.foregroundMuted, marginTop:6}}>▽ Wait for the split, or abandon it, first.</Text>}
      <View style={{flexDirection:"row", flexWrap:"wrap"}}>
        <Button label="Add a station" c={c} disabled={locked} press={() => open("add")}/>
        <Button label="Reorder" c={c} disabled={locked || reorderSlots(detail.stations).filter(slot => !slot.fixed).length < 2}
          press={() => open("reorder")}/>
        <Button label="Change kind…" c={c} disabled={locked || !detail.kinds.length} press={() => open("change_kind")}/>
        <Button label="Split…" c={c} disabled={locked || !issue} press={() => open("split")}/>
      </View>
      {!detail.runStopped && detail.stations.some(item => item.pipeline && item.status !== "done") &&
        <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:6}}>
          Pipeline stations can be skipped only after the order's run stops.</Text>}
      {form && ["add", "reorder", "change_kind", "split"].includes(form.change) && formHere(undefined)}
    </Section>}

    <Section title={"Amendments (" + detail.amendments.length + ")"} c={c}
        note="Changes a person or an agent made to this order's route, with who, when and why.">
      {!detail.amendments.length && <Text style={{color:c.foregroundMuted, marginTop:6}}>None. The order follows its planned route.</Text>}
      {[...detail.amendments].reverse().map(row => <View key={row.id} style={{marginTop:8}}>
        <Text style={{color:c.foreground, fontWeight:"600"}}>{amendmentSymbol(row.action)} {row.summary}</Text>
        <Text style={{color:c.foregroundMuted, fontSize:12}}>
          By {actorName(row.actor)} · {when(row.at)} · revision {row.fromRev}{row.toRev ? " → " + row.toRev : ", route unchanged"}</Text>
        <Text style={{color:c.foreground, fontSize:13}}>Reason: {row.reason}</Text>
      </View>)}
    </Section>

    <Section title={"Soft rules (" + detail.softRules.length + ")"} c={c}
        note="Recorded by the controller, not amendments: stations the order passed without evidence, and inputs a station was reached without. Rules are soft; work went on.">
      {!detail.softRules.length && <Text style={{color:c.foregroundMuted, marginTop:6}}>Nothing recorded.</Text>}
      {detail.softRules.map((rule, index) => <View key={rule.key + rule.entry + index} style={{marginTop:6}}>
        <Text style={{color:c.statusWarning}}>{softRuleText(rule)}</Text>
        <Text style={{color:c.foregroundMuted, fontSize:12}}>
          {rule.recorded ? "Recorded by the controller · " + when(rule.at) : "Seen now; the controller records it on its next pass"}</Text>
      </View>)}
    </Section>

    {(detail.splits.length > 0 || detail.offers.some(row => row.state !== "offered")) &&
      <Section title="Receipts" c={c} note="Splits and answered route offers.">
        {detail.splits.map(split => <Text key={"split" + split.rev} style={{color:c.foreground, marginTop:6}}>
          ↗ {split.kindName ?? split.kind} “{split.title}” · asked at revision {split.rev} · {split.status}
          {split.issue ? " · " + split.issue : ""} · {when(split.updated)}</Text>)}
        {detail.offers.filter(row => row.state !== "offered").map(row =>
          <Text key={"offer" + row.kind + row.toVersion} style={{color:c.foreground, marginTop:6}}>
            ↻ {row.kind} v{row.toVersion}: {row.state}
            {row.decidedBy ? " by " + actorName(row.decidedBy) : ""}{row.decidedAt ? " · " + when(row.decidedAt) : ""}
            {row.reason ? " · " + row.reason : ""}</Text>)}
      </Section>}
    <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:10}}>
      Read from this host's store{shown.isFetching ? " · refreshing…" : ""}. The tracker is never asked to show this order.</Text>
  </View>;
}
