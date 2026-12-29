import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { register } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

register("./tsx-test-loader.mjs", import.meta.url);

const React = await import("react");
const { MAX_RECEIPT_LEN, buildCardWatermarkId, catchupStateSchema, cleanReceiptText, scrubCatchupText } =
  await import("../shared/catchup.ts");
const { catchupStateHandler } = await import("../server/catchup.ts");
const { buildAndonBoard } = await import("../client/andon-view.ts");
const { buildCatchupBoard } = await import("../client/catchup-view.ts");
const { cleanRpcError, formatCatchupError } = await import("../client/board-error.ts");
const { createCatchupStore } = await import("../client/catchup-store.ts");
const { CatchupBoard } = await import("../client/catchup-board.tsx");

const now = 1_800_000_000_000;
const key = "agent:legacy";
const saved = {
  checked: { [key]: now - 30 },
  checkedAck: { [key]: now - 20 },
  watermarks: { [key]: "turn:previous" },
  receipts: {
    [key]: { text: "Report in /var/private/report.txt nsec1abcdefghijklmnopqrstuvwx", source: "summary", at: now - 15, turnId: "t1" },
    "agent:safe": { text: "Ready for review.", source: "excerpt", at: now - 14, turnId: null },
    "run:old": { text: 'Failed with secret="synthetic private value"', source: "status", at: now - 13 },
    "agent:empty": { text: "\u202e\u0000 ---", source: "llm", at: now - 12 },
  },
  updatedAt: now - 10,
};

async function fixture(t, bytes = JSON.stringify(saved)) {
  const dir = await mkdtemp(join(tmpdir(), "catchup-redaction-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = join(dir, "state.json");
  await writeFile(file, bytes);
  return { file, nowMs: now };
}

function assertProjection(state) {
  assert.deepEqual(catchupStateSchema.parse(state), state);
  assert.deepEqual(state.receipts[key], { ...saved.receipts[key], text: "Report in [path] [redacted]" });
  assert.deepEqual(state.receipts["agent:safe"], saved.receipts["agent:safe"]);
  assert.deepEqual(state.receipts["run:old"], { ...saved.receipts["run:old"], text: "Failed with secret=[redacted]" });
  assert.deepEqual(state.receipts["agent:empty"], {
    ...saved.receipts["agent:empty"], text: "Receipt unavailable.",
  });
  for (const field of ["checked", "checkedAck", "watermarks"]) assert.deepEqual(state[field], saved[field]);
}

test("a read projects legacy receipts without rewriting saved state or activity", async (t) => {
  const bytes = JSON.stringify(saved, null, 2);
  const options = await fixture(t, bytes);
  const state = await catchupStateHandler({}, {}, options);
  assertProjection(state);
  assert.equal(state.updatedAt, saved.updatedAt);
  assert.equal(await readFile(options.file, "utf8"), bytes);
});

test("inline Markdown assignments and underscore-bearing credentials are redacted before clipping", async (t) => {
  const raw = "Ready `token=synthetic12345` github_pat_synthetic_1234567890";
  const receipt = { ...saved.receipts[key], text: raw };
  const options = await fixture(t, JSON.stringify({ ...saved, receipts: { [key]: receipt } }));
  const state = await catchupStateHandler({}, {}, options);
  assert.equal(state.receipts[key].text, "Ready token=[redacted] [redacted]");
  assert.equal(cleanReceiptText("Ready `token=" + "x".repeat(500) + "` done"), "Ready token=[redacted] done");
});

const quotedCases = [
  ['Before password: **"synthetic private value"** after', "Before password: [redacted] after"],
  [String.raw`Before password: **"synthetic \"private\" value"** after`, "Before password: [redacted] after"],
  ['Before password: **"synthetic private value', "Before password: [redacted]"],
  ["Before secret=__'synthetic private value'__ after", "Before secret=[redacted] after"],
  ["Before token=~~`synthetic private value`~~ after", "Before token=[redacted] after"],
  ["Before passwd: *“synthetic private value”* after", "Before passwd: [redacted] after"],
  ["Before password: _‘synthetic private value’_ after", "Before password: [redacted] after"],
  ['Before ?token=***"synthetic private & value"***&ok=1 after', "Before ?token=[redacted]&ok=1 after"],
  ["Before ?password=__'synthetic private value'__&ok=1 after", "Before ?password=[redacted]&ok=1 after"],
  ['Before secret=**"synthetic private value"** github_pat_synthetic_1234567890 after',
    "Before secret=[redacted] [redacted] after"],
];

const decoratedCases = [
  ["**password:** `synthetic private value`", "password: [redacted]"],
  ['password: ~~**"synthetic private value"**~~', "password: [redacted]"],
  ["Before __password:__ ``synthetic private value`` after", "Before password: [redacted] after"],
  ["Before **password:** ~~__`synthetic private value", "Before password: [redacted]"],
  ["Before ?**token**=~~__'synthetic private & value'__~~&ok=1 after", "Before ?token=[redacted]&ok=1 after"],
  ["Before **secret**=__~~[redacted]suffix~~__ after", "Before secret=[redacted] after"],
];
for (const label of ["**password:**", "__password__:", "~~**password**~~ **:**", "`password`:", "`password:`"]) {
  for (const value of [
    "`synthetic private value`",
    '~~**"synthetic private value"**~~',
    "__*~~'synthetic private value'~~*__",
    "~~ ** `synthetic private value` ** ~~",
  ]) {
    for (const gap of [" ", "\t  "]) {
      decoratedCases.push(["Before " + label + gap + value + " after", "Before password: [redacted] after"]);
    }
  }
}

const multilineCases = [
  ['{"password":\n  "synthetic private value"}', '{"password": [redacted]}'],
  ["password: ``synthetic ` private value``", "password: [redacted]"],
  ["Before password: `synthetic `` private value` after", "Before password: [redacted] after"],
  ["Before password: ``synthetic ``` private value`` after", "Before password: [redacted] after"],
  ["Before password: `synthetic \\` private value` after", "Before password: [redacted] after"],
  ["Before ``password:``\r\n```synthetic `` private ```` value``` after", "Before password: [redacted] after"],
  ["Before password: ``synthetic ``` private value", "Before password: [redacted]"],
  ["Before password: ``synthetic\n` private value```", "Before password: [redacted]"],
  ['Before password: "synthetic\r\nprivate value', "Before password: [redacted]"],
  ["Before ?token\n=\r\n'synthetic &\nprivate value'&ok=1", "Before ?token= [redacted]&ok=1"],
];
for (const newline of ["\n", "\r\n"]) {
  for (const separator of [newline + ": ", ":" + newline, newline + ":" + newline]) {
    for (const value of [
      '"synthetic \\"private\\"' + newline + 'value"',
      "'synthetic" + newline + "private value'",
      "“synthetic" + newline + "private value”",
      "‘synthetic" + newline + "private value’",
      "``synthetic `" + newline + "private ``` value``",
    ]) {
      multilineCases.push(["Before **password**" + separator + "~~" + value + "~~ after", "Before password: [redacted] after"]);
    }
  }
}

const adjacentCases = [
  ['password=abc&token="synthetic private value"', "password=[redacted]&token=[redacted]"],
  ['password=*** token="synthetic private value"', "password=[redacted] token=[redacted]"],
  ["password=abc&def", "password=[redacted]"],
  ["Before password: `token=synthetic private value` after", "Before password: [redacted] after"],
  ['Before password=*** "token": "synthetic private value" after', 'Before password=[redacted] "token": [redacted] after'],
  ["Before password=abc&def&secret=`synthetic private value` after", "Before password=[redacted]&secret=[redacted] after"],
  ["Before ?password=***&token='synthetic & private value'&ok=1", "Before ?password=[redacted]&token=[redacted]&ok=1"],
  ["Bearer `synthetic12345`", "Bearer [redacted]"],
  ["Before Bearer **``synthetic_12345``** after", "Before Bearer [redacted] after"],
  ["Before Bearer `synthetic private value` after", "Before Bearer [redacted] after"],
  ["Before Bearer synthetic_12345 after", "Before Bearer [redacted] after"],
];
for (const [first, delimiter] of [
  ["abc", "&"], ["abc", "?"], ["abc", ";"], ["***", " "], ["___", " "], ["[redacted]", ", "],
]) {
  for (const [label, clean] of [["**token**=", "token="], ["secret: ", "secret: "]]) {
    for (const value of ["~~'synthetic private value'~~", "``synthetic ` private value``"]) {
      adjacentCases.push([
        "Before password=" + first + delimiter + label + value + " after",
        "Before password=[redacted]" + delimiter + clean + "[redacted] after",
      ]);
    }
  }
}

const bearerCases = [
  ["token=Bearer `synthetic12345`", "token=[redacted]"],
  ["Bearer synthetic12345**private6789**", "Bearer [redacted]"],
  ["Before secret: Bearer `synthetic private value` after", "Before secret: [redacted] after"],
  ["Before token=Bearer synthetic12345&secret='private6789' after", "Before token=[redacted]&secret=[redacted] after"],
  ["Before Bearer ``synthetic ` private\nvalue``suffix after", "Before Bearer [redacted] after"],
  ["Before Bearer ``synthetic ` private\nvalue", "Before Bearer [redacted]"],
  ['Before token="Bearer synthetic12345**private6789**" after', "Before token=[redacted] after"],
  ['Before "Bearer synthetic12345**private6789**" after', 'Before "Bearer [redacted]" after'],
  ["Before 'Bearer synthetic12345'&ok=1 after", "Before 'Bearer [redacted]'&ok=1 after"],
];
for (const [prefix, scheme, marker, tail] of [
  ["", "Bearer ", "Bearer [redacted]", " after"],
  ["password=", "bEaReR\t ", "password=[redacted]", " after"],
  ["?token=", "BEARER\r\n  ", "?token=[redacted]", "&ok=1#next after"],
]) {
  for (const value of [
    "**synthetic**private6789", "synthetic__private__6789", "synthetic12345~~private6789~~",
    "`synthetic`private6789", "synthetic``private``6789", "synthetic12345`private6789`",
    "~~`synthetic12345`~~private6789", "synthetic_12345**`private6789`**",
    "** \t`synthetic private value` **", "~~ \"synthetic private value\" ~~",
    "[redacted]private6789", "[redacted]**private6789**", "[redacted]`private6789`",
    "github_pat_synthetic_123456**private6789**",
  ]) {
    bearerCases.push(["Before " + prefix + scheme + value + tail, "Before " + marker + tail]);
  }
}

const schemeCases = [
  ["token=**Bearer** synthetic12345", "token=[redacted]"],
  ["token=`Bearer` synthetic12345", "token=[redacted]"],
  ['Before token="**Bearer** syntheticWhole private value" after', "Before token=[redacted] after"],
  ["Before token=``Bea**rer** syntheticCode ` private value`` after", "Before token=[redacted] after"],
  ["Before token=``Be`ar`er syntheticNested private value`` after", "Before token=[redacted] after"],
  ["Before token=``Bearer `syntheticInner` private value`` after", "Before token=[redacted] after"],
  ["Before \"Bearer syntheticQuoted\" after", 'Before "Bearer [redacted]" after'],
  ["Before token=**Bearer** [redacted]syntheticTail&secret=syntheticNext after", "Before token=[redacted]&secret=[redacted] after"],
  ["Before token=`Bearer `syntheticGap after", "Before token=[redacted] after"],
  ["Before token=**Bearer** `syntheticUnclosed\nprivate value", "Before token=[redacted]"],
];
for (const scheme of [
  "**Bearer**", "__bEaReR__", "~~ **BEARER** ~~", "`Bearer`", "`` BeArEr ``",
  "'Bearer'", '"Bearer"', "“Bearer”", "Bea**rer**", "**BE**arer", "Be`ar`er", "`Bea`rer",
  "Be``arer``", "~~`Bea**rer**`~~",
]) {
  for (const [prefix, marker, tail] of [
    ["", "Bearer [redacted]", " after"],
    ["token=", "token=[redacted]", " after"],
    ['{"password": ', '{"password": [redacted]', "} after"],
    ["?token=", "?token=[redacted]", "&ok=1#next after"],
  ]) {
    for (const [gap, wrap] of [
      [" ", (id) => id],
      ["\t  ", (id) => "`" + id + " private value`"],
      ["\r\n  ", (id) => '**"' + id + ' private value"**'],
    ]) {
      const sentinel = "syntheticScheme" + schemeCases.length + "Z";
      schemeCases.push(["Before " + prefix + scheme + gap + wrap(sentinel) + tail, "Before " + marker + tail]);
    }
  }
}

const bearerBoundaryCases = [
  ["Bearer token: synthetic12345", "Bearer token: [redacted]"],
  ["Bearer not required", "Bearer not required"],
  ['"Bearer [redacted]". Retry now', '"Bearer [redacted]". Retry now'],
  ["Before Bearer is optional. Retry now", "Before Bearer is optional. Retry now"],
  ["Bearer token missing. Retry now", "Bearer token missing. Retry now"],
  ["Bearer authentication required.", "Bearer authentication required."],
  ["Bearer abcdefg after", "Bearer [redacted] after"],
  ["Bearer `not` required", "Bearer [redacted] required"],
  ["token=Bearer not required", "token=[redacted] required"],
  ["Bearer `token=syntheticInline private value` after", "Bearer [redacted] after"],
  ["Bearer `token:` syntheticLabel after", "Bearer token: [redacted] after"],
  ["Before secret=Bearer token: syntheticNested after", "Before secret=[redacted] token: [redacted] after"],
  ["Before Bearer x7Z after", "Before Bearer [redacted] after"],
  ["Before Bearer token=syntheticQuery&secret=syntheticNeighbor after", "Before Bearer token=[redacted]&secret=[redacted] after"],
];
for (const [label, expected] of [
  ["**password**: ", "password: "], ["'secret'=", "'secret'="],
  ['"token": ', '"token": '], ["`api-key`=", "api-key="], ["access-token: ", "access-token: "],
]) {
  for (const value of ["syntheticAssigned", '"syntheticAssigned private"', "~~`syntheticAssigned private`~~"]) {
    bearerBoundaryCases.push(["Before **bEaReR** " + label + value + " after", "Before Bearer " + expected + "[redacted] after"]);
  }
}
for (const [open, close] of [['"', '"'], ["'", "'"], ["“", "”"], ["‘", "’"]]) {
  for (const suffix of [". Retry now", "! Retry now", "? Retry now", ": retry", ", then retry", "… Retry now"]) {
    const expected = open + "Bearer [redacted]" + close + suffix;
    bearerBoundaryCases.push([open + "Bearer syntheticPunctuation" + close + suffix, expected]);
  }
}

const groupedCases = [
  ["**token=Bearer** synthetic12345", "token=[redacted]"],
  ["`token=Bearer` synthetic12345", "token=[redacted]"],
  ["Before ~~**token=bEaReR**~~ `syntheticNested private value` after", "Before token=[redacted] after"],
  ["Before **`token=Bearer`** syntheticNestedCode after", "Before token=[redacted] after"],
  ["Before `token`**=Bearer** ~~syntheticAdjacent~~ after", "Before token=[redacted] after"],
  ["Before **token=**`Bearer` **syntheticAdjacentCode** after", "Before token=[redacted] after"],
  ['Before ``token=Bearer "syntheticQuoted private value"`` after', "Before token=[redacted] after"],
  ["Before `token=Bearer`\r\n  syntheticLine after", "Before token=[redacted] after"],
  ["Before **token=Bearer** isn't required", "Before token=[redacted] required"],
  ["Before token=Bearer isn’t required", "Before token=[redacted] required"],
  ['Before token="Bearer" isn\'t required', "Before token=[redacted] required"],
  ["Before token=Bearer synthetic's after", "Before token=[redacted] after"],
  ["Before token=Bearer `isn't required` after", "Before token=[redacted] after"],
];

// Wrap every nonempty contiguous group of label, separator, scheme, gap
// and credential. The unique sentinel identifies exactly which group failed.
for (const mark of ["**", "__", "~~", "`", "``"]) {
  for (const [lead, tail] of [["Before ", " after"], ["Before ?", "&ok=1 after"]]) {
    const parts = ["token", "=", "Bearer", " ", ""];
    for (let first = 0; first < parts.length; first++) {
      for (let last = first; last < parts.length; last++) {
        parts[4] = "syntheticGroup" + groupedCases.length + "Z";
        const decorated = [...parts];
        decorated[first] = mark + decorated[first];
        decorated[last] += mark;
        groupedCases.push([lead + decorated.join("") + tail, lead + "token=[redacted]" + tail]);
      }
    }
  }
}

const contractionCases = [
  `"Bearer" isn't supported. Retry now`,
  "“Bearer” isn’t supported. Retry now",
  "Bearer wasn't available. Retry now",
  "Bearer won’t work here. Retry now",
  "'Bearer' doesn't apply here. Retry now",
  "Bearer can’t be used here. Retry now",
].map((text) => [text, text]);

const apostropheCases = [
  ["token=Bearer prefix'private synthetic12345' after", "token=[redacted] after"],
  ["Authorization: Bearer syntheticsecret's expiration", "Authorization: Bearer [redacted] expiration"],
  ["Before Bearer prefix‘private syntheticCurly’ after", "Before Bearer [redacted] after"],
  ["Before Bearer prefix'private syntheticUnclosed", "Before Bearer [redacted]"],
  ["Before Bearer prefix’private syntheticUnclosed", "Before Bearer [redacted]"],
  ["Bearer isn't private syntheticQuoted' after", "Bearer [redacted] after"],
  ["?token=Bearer prefix'private & syntheticQuery'tail&ok=1", "?token=[redacted]&ok=1"],
  ["Authorization: **Bearer** isn't required", "Authorization: Bearer [redacted] required"],
  ['Proxy-Authorization: "Bearer" isn’t supported.', "Proxy-Authorization: Bearer [redacted] supported."],
  ["Authorization: Bearer not required", "Authorization: Bearer [redacted] required"],
  ["authorization = Bearer is optional", "authorization = Bearer [redacted] optional"],
  ["token=Bearer won't work", "token=[redacted] work"],
  ["Bearer shouldn't fail. Retry now", "Bearer shouldn't fail. Retry now"],
  ["Bearer wouldn’t work. Retry now", "Bearer wouldn’t work. Retry now"],
];
for (const [lead, masked] of [
  ["Bearer ", "Bearer [redacted]"],
  ["Authorization: Bearer ", "Authorization: Bearer [redacted]"],
  ["token=Bearer ", "token=[redacted]"],
]) {
  for (const stem of ["cedar", "amethyst", "cinnamon", "syntheticsecret"]) {
    for (const quote of ["'", "’"]) {
      const prefix = lead + stem + quote;
      for (const suffix of ["s", "t", "re", "ve", "ll", "d", "m"]) {
        apostropheCases.push([prefix + suffix + " expiration", masked + " expiration"]);
      }
      for (const fragment of ["private", "s", "t"]) {
        const sentinel = "syntheticFragment" + apostropheCases.length;
        apostropheCases.push([prefix + fragment + " " + sentinel + quote + " after", masked + " after"]);
      }
    }
  }
}

const assignmentBoundaryCases = [
  ["Bearer isn't supported. secret='private synthetic12345'", "Bearer isn't supported. secret=[redacted]"],
  ["Note: Bearer not required", "Note: Bearer not required"],
  ["Note: Bearer isn't supported. Retry now", "Note: Bearer isn't supported. Retry now"],
  ['"Authorization": **Bearer** not required', '"Authorization": Bearer [redacted] required'],
  ["**Proxy-Authorization:** Bearer not required", "Proxy-Authorization: Bearer [redacted] required", "**Proxy-Authorization:** Bearer [redacted] required"],
  ["`Authorization:` Bearer isn't required", "Authorization: Bearer [redacted] required", "`Authorization:` Bearer [redacted] required"],
  ["token=Bearer prefix's private; token=plain, syntheticFragment' after", "token=[redacted] after"],
  ["Bearer prefix'private; secret=syntheticUnclosed", "Bearer [redacted]"],
  ["Bearer isn't supported. secret=\"one's private syntheticText\" after", "Bearer isn't supported. secret=[redacted] after"],
];
for (const [lead, masked, prose] of [
  ["Note: Bearer ", "Note: Bearer [redacted]", true],
  ["Proxy-Authorization: Bearer ", "Proxy-Authorization: Bearer [redacted]", false],
  ["**token**: Bearer ", "token: [redacted]", false],
]) {
  for (const apostrophe of ["'", "’"]) {
    const contraction = "isn" + apostrophe + "t supported.";
    for (const [word, result] of [
      [contraction, prose ? lead + contraction : masked + " supported."],
      ["syntheticStem" + apostrophe + "s expiration.", masked + " expiration."],
    ]) {
      const sentinel = "private syntheticNext" + assignmentBoundaryCases.length;
      for (const [field, clean] of [
        ["secret='" + sentinel + "'", "secret=[redacted]"],
        ["'secret'=\"" + sentinel + "\"", "'secret'=[redacted]"],
        ["password=‘" + sentinel + "’", "password=[redacted]"],
        ["**token**=~~'" + sentinel + "'~~", "token=[redacted]"],
      ]) {
        assignmentBoundaryCases.push([lead + word + " " + field + " after", result + " " + clean + " after"]);
      }
    }
  }
}

const adjacentSpanCases = [
  ["token=Bearer prefix's syntheticFragment; token='", "token=[redacted]"],
  ["Bearer isn't supported. secret=Bearer stem'private synthetic12345' after",
    "Bearer isn't supported. secret=[redacted] after"],
  ["Bearer isn't supported. secret=Bearer stem'private syntheticEnd'",
    "Bearer isn't supported. secret=[redacted]"],
  ["Bearer isn't supported. secret=stem'private syntheticBare'tail after",
    "Bearer isn't supported. secret=[redacted] after"],
  ["Bearer isn’t supported. secret=stem’private syntheticBare’tail after",
    "Bearer isn’t supported. secret=[redacted] after"],
  ["Bearer isn't supported. secret='private syntheticQuoted'syntheticTail after",
    "Bearer isn't supported. secret=[redacted] after"],
  ["Bearer isn't supported. secret=Bearer stem'private syntheticUnclosed", "Bearer [redacted]"],
  ["Bearer isn't supported. secret=Bearer stem'private syntheticFirst'\"syntheticUnclosed", "Bearer [redacted]"],
  ["Bearer isn't supported. secret=Bearer stem\"one's private syntheticInner\" after",
    "Bearer isn't supported. secret=[redacted] after"],
  ["Bearer isn't supported. secret=Bearer stem`one's private syntheticCode` after",
    "Bearer isn't supported. secret=[redacted] after"],
  ["Bearer prefix's syntheticBefore; token='private syntheticAfter' after", "Bearer [redacted] after"],
  ["Bearer prefix's syntheticBefore token='private syntheticAfter' after", "Bearer [redacted] after"],
  ["Bearer prefix's syntheticBefore; 'secret'=\"private syntheticUnclosed", "Bearer [redacted]"],
];
for (const [apostrophe, open] of [["'", "'"], ["’", "‘"]]) {
  for (const [lead, safe] of [
    ["Bearer isn" + apostrophe + "t supported.", "Bearer isn" + apostrophe + "t supported."],
    ["Bearer syntheticStem" + apostrophe + "s expiration.", "Bearer [redacted] expiration."],
  ]) {
    for (const prefix of ["", "Bearer ", "Bearer stem", "Bearer [redacted]stem"]) {
      const value = open + "private syntheticSpan" + adjacentSpanCases.length + "; token=plain & part";
      adjacentSpanCases.push([
        lead + " secret=" + prefix + value + apostrophe + " after",
        safe + " secret=[redacted] after",
      ]);
    }
  }
  for (const suffix of ["s", "t", "re"]) {
    const fragment = "token=Bearer prefix" + apostrophe + suffix + " syntheticFragment; token=";
    adjacentSpanCases.push(
      [fragment + "plain & syntheticEnd" + apostrophe + " after", "token=[redacted] after"],
      [fragment + apostrophe, "token=[redacted]"],
      [fragment + "Bearer stem" + apostrophe + "private syntheticUnclosed", "token=[redacted]"],
    );
  }
}

const compositionCases = [
  ['Before "token=alpha" secret="private synthetic12345" after',
    'Before "token=[redacted]" secret=[redacted] after'],
  ["Bearer isn't supported.\nRetry with secret='private synthetic12345'",
    "Bearer isn't supported. · Retry with secret=[redacted]",
    "Bearer isn't supported.\nRetry with secret=[redacted]"],
  ["Bearer isn’t supported. Retry now with secret=‘private syntheticNext’",
    "Bearer isn’t supported. Retry now with secret=[redacted]"],
  ["Bearer isn't available\nPlease retry with token=stem'private syntheticNext'",
    "Bearer isn't available · Please retry with token=[redacted]",
    "Bearer isn't available\nPlease retry with token=[redacted]"],
  ["Bearer isn't supported. Retry with secret='private syntheticUnclosed", "Bearer [redacted]"],
  ["Bearer prefix's syntheticFirst. Retry with token='private syntheticSecond' after", "Bearer [redacted] after"],
  ["token=Bearer prefix's syntheticFirst.\nRetry with secret=plain syntheticSecond' after", "token=[redacted] after"],
  ["Bearer isn't private. Retry with syntheticQuoted' after", "Bearer [redacted] after"],
];

// Each form has an independent expected projection. Crossing both orders
// catches a first field stealing the opener of the second field's value.
const fieldForms = [
  ['"KEY=VALUE"', '"KEY=[redacted]"'],
  ["'KEY=VALUE'", "'KEY=[redacted]'"],
  ["“KEY=VALUE”", "“KEY=[redacted]”"],
  ['"KEY"="private VALUE"', '"KEY"=[redacted]'],
  ["‘KEY’=‘private VALUE’", "‘KEY’=[redacted]"],
  ["KEY=stem'private VALUE'tail", "KEY=[redacted]"],
  ['"KEY=stem\'private VALUE\'tail"', '"KEY=[redacted]"'],
  ["'KEY=Bearer stem\"private VALUE\"'", "'KEY=[redacted]'"],
  ["**KEY**=~~'private VALUE'~~", "KEY=[redacted]"],
  ["`KEY=VALUE`", "KEY=[redacted]"],
];
function sensitiveField([raw, masked], key, sentinel) {
  return [raw.replace("KEY", key).replace("VALUE", sentinel), masked.replace("KEY", key)];
}
for (const left of fieldForms) {
  for (const right of fieldForms) {
    for (const gap of [" ", ". Retry with ", "\nRetry with "]) {
      const id = compositionCases.length;
      const [first, safeFirst] = sensitiveField(left, "token", "syntheticLeft" + id);
      const [second, safeSecond] = sensitiveField(right, "secret", "syntheticRight" + id);
      const direct = "Before " + safeFirst + gap + safeSecond + " after";
      compositionCases.push([
        "Before " + first + gap + second + " after",
        direct.replace("\n", " · "),
        direct,
      ]);
    }
  }
}

const escapedOuter = String.raw`Before "token=alpha\"synthetic12345" after`;
const outerDelimiterCases = [
  [escapedOuter, 'Before "token=[redacted]" after'],
  ['Before "token=" secret="private synthetic12345" after', 'Before "token=[redacted]" secret=[redacted] after'],
  [String.raw`Before "token"="alpha\"private syntheticKey" after`, 'Before "token"=[redacted] after'],
  [String.raw`Before "token=stem'private syntheticPart'\"syntheticTail" after`, 'Before "token=[redacted]" after'],
  [String.raw`Before "Bearer alpha\"private syntheticBearer" after`, 'Before "Bearer [redacted]" after'],
  [String.raw`Before "token=Bearer alpha\"private syntheticAssigned" after`, 'Before "token=[redacted]" after'],
  [String.raw`Before "token=alpha\"private syntheticLeft secret="private syntheticRight" after`,
    'Before "token=[redacted]'],
  [String.raw`Bearer isn't supported. Retry with 'secret=alpha\'private syntheticNext' after`,
    "Bearer isn't supported. Retry with 'secret=[redacted]' after"],
  [String.raw`Bearer isn't supported. Retry with 'secret=alpha\'private syntheticMissing`, "Bearer [redacted]"],
  ["Before ``token=alpha\\``private ` syntheticCode`` after", "Before token=[redacted] after"],
  ["Before ``token=alpha\\\\`` secret='private syntheticNext' after", "Before token=[redacted] secret=[redacted] after"],
];
for (const [open, close] of [['"', '"'], ["'", "'"], ["“", "”"]]) {
  for (const count of [1, 2, 3, 4]) {
    const slashes = "\\".repeat(count);
    const prefix = open + "token=syntheticLeft" + slashes + close;
    const masked = open + "token=[redacted]" + close;
    // Odd runs escape the delimiter. Even runs end the field, leaving
    // the following prose and the next assignment outside the mask.
    const field = count % 2 ? prefix + " private syntheticTail" + close : prefix;
    for (const gap of ["", "  "]) {
      const empty = open + "secret=" + gap + close;
      const safeEmpty = open + "secret=" + (gap ? " " : "") + "[redacted]" + close;
      outerDelimiterCases.push(
        ["Before " + field + ". Retry with " + empty + " after", "Before " + masked + ". Retry with " + safeEmpty + " after"],
        ["Before " + empty + " " + field + ". Retry now", "Before " + safeEmpty + " " + masked + ". Retry now"],
      );
    }
    if (count % 2) {
      outerDelimiterCases.push(["Before " + prefix + " private syntheticMissing", "Before " + open + "token=[redacted]"]);
    }
  }
}

const overlapCases = [
  ['Before "token=alpha. Retry with secret=Bearer "private syntheticRight" after', 'Before "token=[redacted]'],
  ['Before "token=alpha. Retry with "secret"="private syntheticRight" after', 'Before "token=[redacted]'],
  ['Before "token=alpha". Retry with secret=Bearer "private syntheticRight" after',
    'Before "token=[redacted]". Retry with secret=[redacted] after'],
  ['Before "token=alpha". Retry with "secret"="private syntheticRight" after',
    'Before "token=[redacted]". Retry with "secret"=[redacted] after'],
  ['Before "token=syntheticLeft secret=stem@host"private syntheticRight" after', 'Before "token=[redacted]'],
  ['Before "token=syntheticLeft" secret=stem@host"private syntheticRight" after',
    'Before "token=[redacted]" secret=[redacted] after'],
  ["Before ``token=syntheticLeft secret=Bearer ``private syntheticRight`` after", "Before token=[redacted]"],
  ["Before ``token=syntheticLeft`` secret=Bearer ``private syntheticRight`` after",
    "Before token=[redacted] secret=[redacted] after"],
];

// Remove only the first field's closer. Each malformed row has a matching
// intact control that must retain both labels, punctuation and Retry text.
for (const [first, masked, incomplete] of [
  ['"token=LEFT"', '"token=[redacted]"', '"token=[redacted]'],
  ['token="LEFT"', "token=[redacted]", "token=[redacted]"],
  ['token=stem"LEFT"', "token=[redacted]", "token=[redacted]"],
  ['token=Bearer "LEFT"', "token=[redacted]", "token=[redacted]"],
  ['"Bearer LEFT"', '"Bearer [redacted]"', '"Bearer [redacted]'],
]) {
  for (const [second, safe] of [
    ["secret=RIGHT", "secret=[redacted]"],
    ['secret="private RIGHT"', "secret=[redacted]"],
    ['"secret"=RIGHT', '"secret"=[redacted]'],
    ['"secret"="private RIGHT"', '"secret"=[redacted]'],
    ['secret=Bearer "private RIGHT"', "secret=[redacted]"],
    ['**secret**=Bearer stem"private RIGHT"tail', "secret=[redacted]"],
    ['secret=stem"private RIGHT"tail', "secret=[redacted]"],
    ['Bearer "private RIGHT"', "Bearer [redacted]"],
  ]) {
    for (const gap of [" ", ". Retry with ", "\nRetry with "]) {
      const id = overlapCases.length;
      const left = first.replace("LEFT", "syntheticLeft" + id);
      const right = second.replace("RIGHT", "syntheticRight" + id);
      const direct = "Before " + masked + gap + safe + " after";
      overlapCases.push(
        ["Before " + left + gap + right + " after", direct.replace("\n", " · "), direct],
        ["Before " + left.slice(0, -1) + gap + right + " after", "Before " + incomplete],
      );
    }
  }
}

const ownershipCases = [
  ['Before "token=Bearer secret="private syntheticRight" after', 'Before "token=[redacted]'],
  ['Before token="use Authorization: Bearer synthetic12345 here". Retry now', 'Before token=[redacted]. Retry now'],
  ['Before token="Authorization: Bearer syntheticOne here and secret=Bearer syntheticTwo here". Retry now',
    'Before token=[redacted]. Retry now'],
  ['Before token="use Authorization: Bearer syntheticOne here and Bearer "private syntheticTwo" after',
    'Before token=[redacted]'],
  ['Before token="use Authorization: Bearer syntheticOne here and secret=Bearer "private syntheticTwo" after',
    'Before token=[redacted]'],
  ['Before token="Authorization: Bearer secret=Bearer syntheticNested here". Retry now',
    'Before token=[redacted]'],
  ['Before token="use Authorization: Bearer Bearer syntheticNested here". Retry now',
    'Before token=[redacted]'],
  ['Before token=Bearer Bearer "private syntheticRight" after', 'Before token=[redacted]'],
];

// Exercise the same payload at its first character and after prose, both
// inside a quoted assignment and inside the value of an ordinary label.
for (const [prefix, marker, closer] of [
  ['"token=Bearer ', '"token=[redacted]', '"'],
  ['"token=', '"token=[redacted]', '"'],
  ['token="', 'token=[redacted]', ''],
  ['token=Bearer "', 'token=[redacted]', ''],
]) {
  for (const lead of ["", "use "]) {
    for (const label of ["secret=", "**secret**=", "Authorization: ", "**Proxy-Authorization**: "]) {
      const header = "Before " + prefix + lead + label;
      const sentinel = "syntheticInner" + ownershipCases.length;
      const safe = "Before " + marker;
      ownershipCases.push(
        [header + "Bearer " + sentinel + ' here". Retry now', safe + closer + ". Retry now"],
        [header + "Bearer stem\"private " + sentinel + '" after', safe],
        [header + '"private ' + sentinel + '" after', safe],
      );
    }
  }
}

const periodCases = [
  ["Before token=secret=synthetic. Retry now", "Before token=[redacted]. Retry now"],
  ["Before token=secret=synthetic.part. Retry now", "Before token=[redacted]. Retry now"],
  ["Before token=secret=synthetic.part Retry now", "Before token=[redacted] Retry now"],
  ["Before token=secret=x. Retry now", "Before token=[redacted]. Retry now"],
  ["Before token=. Retry now", "Before token=[redacted] Retry now"],
  ["Before token=secret=synthetic.", "Before token=[redacted]"],
  ["Before token=secret=synthetic.\nRetry now", "Before token=[redacted]. · Retry now", "Before token=[redacted].\nRetry now"],
  ['Before "token=secret=synthetic."private syntheticRight" after', 'Before "token=[redacted]'],
  ['Before token="secret=synthetic. Retry now', "Before token=[redacted]"],
];

async function assertQuotedReceipts(t, cases) {
  const receipts = Object.fromEntries(cases.map(([text], i) => [
    "agent:quoted-" + i, { ...saved.receipts[key], text },
  ]));
  const options = await fixture(t, JSON.stringify({ ...saved, receipts }));
  const state = await catchupStateHandler({}, {}, options);
  for (const [i, [raw, expected, direct = expected]] of cases.entries()) {
    assert.equal(scrubCatchupText(raw), direct);
    assert.equal(cleanReceiptText(raw), expected);
    assert.equal(cleanReceiptText(expected), expected);
    assert.deepEqual(state.receipts["agent:quoted-" + i], { ...saved.receipts[key], text: expected });
  }
}

test("emphasized quoted credentials are fully redacted in receipts without losing surrounding text", async (t) => {
  await assertQuotedReceipts(t, quotedCases);
});

test("receipts preserve quoted boundaries through decorated labels, separators and nested emphasis", async (t) => {
  await assertQuotedReceipts(t, decoratedCases);
});

test("receipts redact multiline assignments and require exact backtick runs", async (t) => {
  await assertQuotedReceipts(t, multilineCases);
});

test("receipts isolate adjacent credentials and redact Bearer tokens before clipping", async (t) => {
  await assertQuotedReceipts(t, adjacentCases);
  for (const [, expected] of adjacentCases) assert.equal(scrubCatchupText(expected), expected);
  assert.equal(cleanReceiptText("Bea`rer " + "synthetic".repeat(80), 24), "Bearer [redacted]");
});

test("direct scrubbing and receipts redact complete formatted Bearer spans", async (t) => {
  await assertQuotedReceipts(t, bearerCases);
  for (const [raw, expected] of bearerCases) {
    const scrubbed = scrubCatchupText(raw);
    assert.doesNotMatch(scrubbed, /synthetic|private|12345|6789|suffix/i);
    assert.equal(scrubCatchupText(scrubbed), expected);
    assert.equal(cleanReceiptText(scrubbed), expected);
  }
});

test("decorated Bearer schemes redact before receipt projection and clipping", async (t) => {
  await assertQuotedReceipts(t, schemeCases);
  for (const [raw, expected] of schemeCases) {
    const scrubbed = scrubCatchupText(raw);
    assert.equal(scrubCatchupText(scrubbed), expected);
    assert.equal(cleanReceiptText(scrubbed), expected);
    assert.equal(cleanReceiptText(raw, expected.length), expected);
    assert.doesNotMatch(scrubbed, /synthetic|private/i);
  }
});

test("Bearer preserves following assignments, ordinary prose and outer punctuation in receipts", async (t) => {
  await assertQuotedReceipts(t, bearerBoundaryCases);
  for (const [raw, expected] of bearerBoundaryCases) {
    const scrubbed = scrubCatchupText(raw);
    assert.doesNotMatch(scrubbed, /synthetic|private/i);
    assert.equal(scrubCatchupText(scrubbed), expected);
    assert.equal(cleanReceiptText(scrubbed), expected);
    assert.equal(cleanReceiptText(raw, expected.length), expected);
  }
});

test("grouped Bearer assignments redact through projection and keep contractions in prose", async (t) => {
  const cases = [...groupedCases, ...contractionCases];
  await assertQuotedReceipts(t, cases);
  for (const [raw, expected] of cases) {
    const scrubbed = scrubCatchupText(raw);
    assert.doesNotMatch(scrubbed, /synthetic|12345|private/i);
    assert.equal(scrubCatchupText(scrubbed), expected);
    assert.equal(cleanReceiptText(scrubbed), expected);
    assert.equal(cleanReceiptText(raw, expected.length), expected);
  }
});

test("receipts prioritize quoted Bearer fragments over apostrophe suffixes", async (t) => {
  await assertQuotedReceipts(t, apostropheCases);
  for (const [raw, expected] of apostropheCases) {
    const scrubbed = scrubCatchupText(raw);
    assert.doesNotMatch(scrubbed, /synthetic|private|cedar|amethyst|cinnamon|prefix/i);
    assert.equal(scrubCatchupText(scrubbed), expected);
    assert.equal(cleanReceiptText(scrubbed), expected);
    assert.equal(cleanReceiptText(raw, expected.length), expected);
  }
});

test("receipts preserve independent assignment boundaries after Bearer prose and possessives", async (t) => {
  await assertQuotedReceipts(t, assignmentBoundaryCases);
  for (const [raw, expected, direct = expected] of assignmentBoundaryCases) {
    const scrubbed = scrubCatchupText(raw);
    assert.doesNotMatch(scrubbed, /synthetic|private|prefix/i);
    assert.equal(scrubCatchupText(scrubbed), direct);
    assert.equal(cleanReceiptText(scrubbed), expected);
    assert.equal(cleanReceiptText(raw, expected.length), expected);
  }
});

test("receipts distinguish complete adjacent spans from partial fields inside Bearer fragments", async (t) => {
  await assertQuotedReceipts(t, adjacentSpanCases);
  for (const [raw, expected] of adjacentSpanCases) {
    const scrubbed = scrubCatchupText(raw);
    assert.doesNotMatch(scrubbed, /synthetic|private|prefix|stem|tail/i);
    assert.equal(scrubCatchupText(scrubbed), expected);
    assert.equal(cleanReceiptText(scrubbed), expected);
    assert.equal(cleanReceiptText(raw, expected.length), expected);
  }
});

test("receipts preserve independently masked fields and Retry prose under composition", async (t) => {
  for (const form of fieldForms) {
    const [raw, expected] = sensitiveField(form, "token", "syntheticSingle");
    assert.equal(scrubCatchupText(raw), expected);
  }
  await assertQuotedReceipts(t, compositionCases);
  for (const [raw, expected, direct = expected] of compositionCases) {
    const scrubbed = scrubCatchupText(raw);
    assert.doesNotMatch(scrubbed, /alpha|synthetic|private|stem|tail/i);
    assert.equal(scrubCatchupText(scrubbed), direct);
    assert.equal(cleanReceiptText(scrubbed), expected);
    assert.equal(cleanReceiptText(raw, expected.length), expected);
  }
});

test("receipts honor escaped outer delimiters and isolate empty assignments", async (t) => {
  assert.equal(escapedOuter.split("\\").length, 2);
  assert.ok(escapedOuter.includes('alpha\\"synthetic12345'));
  await assertQuotedReceipts(t, outerDelimiterCases);
  for (const [raw, expected] of outerDelimiterCases) {
    const scrubbed = scrubCatchupText(raw);
    assert.doesNotMatch(scrubbed, /alpha|synthetic|private|stem|tail/i);
    assert.equal(scrubCatchupText(scrubbed), expected);
    assert.equal(cleanReceiptText(scrubbed), expected);
    assert.equal(cleanReceiptText(raw, expected.length), expected);
  }
});

test("receipts mask overlapping fields and preserve intact pairs", async (t) => {
  await assertQuotedReceipts(t, overlapCases);
  for (const [raw, expected, direct = expected] of overlapCases) {
    const scrubbed = scrubCatchupText(raw);
    assert.doesNotMatch(scrubbed, /alpha|synthetic|private|stem|tail/i);
    assert.equal(scrubCatchupText(scrubbed), direct);
    assert.equal(cleanReceiptText(scrubbed), expected);
    assert.equal(cleanReceiptText(raw, expected.length), expected);
  }
});

test("receipts distinguish owned Bearer schemes from nested fields at payload boundaries", async (t) => {
  await assertQuotedReceipts(t, ownershipCases);
  for (const [raw, expected] of ownershipCases) {
    const scrubbed = scrubCatchupText(raw);
    assert.doesNotMatch(scrubbed, /synthetic|private|stem/i);
    assert.equal(scrubCatchupText(scrubbed), expected);
    assert.equal(cleanReceiptText(scrubbed), expected);
    assert.equal(cleanReceiptText(raw, expected.length), expected);
  }
});

test("receipts preserve sentence periods after nested bare values", async (t) => {
  await assertQuotedReceipts(t, periodCases);
  for (const [raw, expected, direct = expected] of periodCases) {
    const scrubbed = scrubCatchupText(raw);
    assert.equal(scrubCatchupText(scrubbed), direct);
    assert.equal(cleanReceiptText(scrubbed), expected);
  }
});

test("repeat scrubbing preserves complete markers without trusting a marker prefix", () => {
  for (const clean of [scrubCatchupText, cleanReceiptText]) {
    for (const [raw, expected] of [
      ["secret=[redacted]suffix", "secret=[redacted]"],
      ["?token=[redacted]suffix&ok=1", "?token=[redacted]&ok=1"],
      ["secret=synthetic12345, safe", "secret=[redacted], safe"],
      ["?token=synthetic&password=private#next", "?token=[redacted]&password=[redacted]#next"],
    ]) {
      assert.equal(clean(raw), expected);
      assert.equal(clean(clean(expected)), expected);
    }
  }
});

test("empty receipt text preserves checked and same-time turn changes on finished and idle cards", async (t) => {
  const at = now - 1000;
  const agents = ["finished", "idle"].map((id) => ({
    id, workspaceId: id, provider: "codex", model: "gpt-5.4", status: "idle", title: id,
    requiresAttention: id === "finished", attentionReason: id === "finished" ? "finished" : null,
    lastActivityAt: new Date(id === "finished" ? at : at - 1000).toISOString(),
    backgroundWorkCount: 0, cwd: "/repo/example", projectLabel: "example", isRunWorker: false,
    runId: null, issueRef: null, orderUpTitle: null, actor: null, channelLabel: null,
  }));
  const input = { projects: [], workspaces: [], agents, board: null, builder: null, nowMs: now };
  const andon = buildAndonBoard(input);
  assert.deepEqual(andon.attention.map((item) => item.badgeLabel), ["FINISHED"]);
  const byAgent = (value) => Object.fromEntries(agents.map(({ id }) => ["agent:" + id, value]));
  const checkedTurn = buildCardWatermarkId({ activityMs: at, turnId: "turn-1" });
  assert.ok(checkedTurn);
  for (const [turnId, bucket] of [["turn-1", "done_today"], ["turn-2", "ready_to_check"]]) {
    const receipt = { text: "\u202e ---", at, source: "status", turnId };
    const options = await fixture(t, JSON.stringify({
      checked: byAgent(at), checkedAck: byAgent(now), watermarks: byAgent(checkedTurn),
      receipts: byAgent(receipt), updatedAt: now,
    }));
    const catchupState = await catchupStateHandler({}, {}, options);
    const model = buildCatchupBoard({ ...input, andon, catchupState, localDayStartMs: now - 60_000 });
    assert.deepEqual(model.cards.map((card) => card.key).sort(), ["agent:finished", "agent:idle"]);
    for (const card of model.cards) {
      assert.deepEqual(catchupState.receipts[card.key], { ...receipt, text: "Receipt unavailable." });
      assert.equal(card.receipt, "Receipt unavailable.");
      assert.equal(card.activityMs, at);
      assert.equal(card.watermarkId, buildCardWatermarkId({ activityMs: at, turnId }));
      const expectedBucket = card.key === "agent:idle" ? "done_today" : bucket;
      assert.equal(card.bucket, expectedBucket);
      assert.equal(card.unseen, expectedBucket === "ready_to_check");
    }
  }
});

test("a mixed backfill projects the final merged state including unrequested receipts", async (t) => {
  const options = await fixture(t);
  const fetched = [];
  const refetch = async () => ({
    entries: [{ item: {
      type: "assistant_message",
      text: "New Bearer synthetic12345 `secret=synthetic12345` ?token=synthetic12345&ok=1",
    } }],
  });
  const paseo = {
    agents: {
      ref(id) {
        fetched.push(id);
        return { timeline: { refetch } };
      },
    },
  };
  const state = await catchupStateHandler({ agentIds: ["legacy", "new"] }, { paseo }, options);
  assert.deepEqual(fetched, ["new"]);
  assertProjection(state);
  assert.deepEqual(state.receipts["agent:new"], {
    text: "New Bearer [redacted] secret=[redacted] ?token=[redacted]&ok=1",
    source: "excerpt", at: now, turnId: null,
  });
  assert.equal(state.updatedAt, now);
  assert.deepEqual(await catchupStateHandler({}, {}, options), state);
});

test("bad JSON and invalid state reject without quoting the file or overwriting it", async (t) => {
  for (const bytes of ["synthetic-invalid", '{"checked":{"private-key":false}}']) {
    const options = await fixture(t, bytes);
    await assert.rejects(catchupStateHandler({}, {}, options), { message: "Invalid catch-up state file." });
    assert.equal(await readFile(options.file, "utf8"), bytes);
  }
});

test("board errors preserve safe context, redact before clipping and never stringify unknown values", () => {
  assert.equal(formatCatchupError("Request failed: Disk full requestType=read code=503"), "Disk full");
  assert.equal(cleanRpcError("Failed at /tmp/private/log"), "Failed at [path]");
  assert.equal(formatCatchupError(new Error("Request failed: code=503")), "Failed to load catch-up state.");
  assert.equal(formatCatchupError("\u202e ---"), "Failed to load catch-up state.");
  assert.equal(formatCatchupError({ toString: () => "private" }), "Failed to load catch-up state.");
  const long = formatCatchupError('secret="' + "x".repeat(500) + '" ' + "more ".repeat(100));
  assert.match(long, /^secret=\[redacted\] more .*…$/);
  assert.ok(long.length <= MAX_RECEIPT_LEN);
});

// Walk the existing TSX harness output, including the real Retry button.
function* rendered(node) {
  if (Array.isArray(node)) {
    for (const child of node) yield* rendered(child);
  } else if (typeof node === "string") {
    yield node;
  } else if (typeof node?.type === "function") {
    React.__beginRender([], () => {});
    yield* rendered(node.type(node.props));
  } else if (node?.props) {
    yield node;
    yield* rendered(node.props.children);
  }
}

function renderBoard(snap, onRetryCatchup) {
  return [...rendered(React.createElement(CatchupBoard, {
    model: { cards: [], counts: {}, waitingCount: 0, oldestWaiting: null },
    compact: false,
    c: {},
    catchupErrorText: snap.loadError,
    catchupHasLoaded: snap.hasLoaded,
    catchupLoading: snap.loading,
    callbacks: { onRetryCatchup },
  }))];
}

async function assertQuotedErrors(t, cases) {
  for (const [raw, expected] of cases) {
    const error = new Error("Request failed: " + raw + " code=503");
    const store = createCatchupStore({
      now: () => now,
      checkRpc: assert.fail,
      uncheckRpc: assert.fail,
      fetchState: async () => { throw error; },
      formatError: formatCatchupError,
    });
    t.after(() => store.dispose());
    assert.equal(await store.refresh(), false);
    assert.equal(store.getSnapshot().loadError, expected);
    const tree = renderBoard(store.getSnapshot(), assert.fail);
    assert.ok(tree.includes(expected));
    assert.doesNotMatch(tree.filter((item) => typeof item === "string").join(" "), /synthetic|private|code=503/);
  }
}

test("rendered refresh errors redact emphasized quoted values and preserve safe context", async (t) => {
  await assertQuotedErrors(t, quotedCases);
});

test("rendered errors preserve quoted boundaries through decorated labels, separators and nested emphasis", async (t) => {
  await assertQuotedErrors(t, decoratedCases);
});

test("rendered errors redact multiline assignments and require exact backtick runs", async (t) => {
  await assertQuotedErrors(t, multilineCases);
});

test("rendered errors isolate adjacent credentials and redact the final Bearer display", async (t) => {
  await assertQuotedErrors(t, [...adjacentCases, ["Bea`rer synthetic12345", "Bearer [redacted]"]]);
});

test("rendered errors redact complete formatted Bearer spans without losing safe context", async (t) => {
  await assertQuotedErrors(t, bearerCases);
});

test("rendered errors redact decorated Bearer schemes and keep neighboring text", async (t) => {
  await assertQuotedErrors(t, schemeCases);
});

test("rendered Bearer errors preserve following assignments, prose and outer punctuation", async (t) => {
  await assertQuotedErrors(t, bearerBoundaryCases);
});

test("rendered errors hide grouped Bearer assignments and retain contractions and Retry guidance", async (t) => {
  await assertQuotedErrors(t, [...groupedCases, ...contractionCases]);
});

test("rendered errors prioritize quoted Bearer fragments over apostrophe suffixes", async (t) => {
  await assertQuotedErrors(t, apostropheCases);
});

test("rendered errors preserve independent assignment boundaries after Bearer prose and possessives", async (t) => {
  await assertQuotedErrors(t, assignmentBoundaryCases);
});

test("rendered errors distinguish complete adjacent spans from partial fields inside Bearer fragments", async (t) => {
  await assertQuotedErrors(t, adjacentSpanCases);
});

test("rendered errors preserve independently masked fields and Retry prose under composition", async (t) => {
  await assertQuotedErrors(t, compositionCases);
});

test("rendered errors honor escaped outer delimiters and isolate empty assignments", async (t) => {
  await assertQuotedErrors(t, outerDelimiterCases);
});

test("rendered errors mask overlapping fields and preserve intact pairs", async (t) => {
  await assertQuotedErrors(t, overlapCases);
});

test("rendered errors distinguish owned Bearer schemes from nested fields at payload boundaries", async (t) => {
  await assertQuotedErrors(t, ownershipCases);
});

test("rendered errors preserve sentence periods after nested bare values", async (t) => {
  await assertQuotedErrors(t, periodCases);
});

test("a failed refresh renders a safe banner and Retry clears it on recovery", async (t) => {
  let calls = 0;
  const store = createCatchupStore({
    now: () => now,
    checkRpc: assert.fail,
    uncheckRpc: assert.fail,
    fetchState: async () => {
      if (++calls === 2) {
        throw new Error("Request failed: Offline Bearer synthetic12345 at /tmp/private/log `token=synthetic12345` code=500");
      }
      return { checked: {}, receipts: {}, updatedAt: now };
    },
    formatError: formatCatchupError,
  });
  t.after(() => store.dispose());
  const render = () => renderBoard(store.getSnapshot(), () => store.refresh());
  assert.equal(await store.refresh(), true);
  assert.equal(await store.refresh(), false);
  const tree = render();
  const text = tree.filter((item) => typeof item === "string").join(" ");
  assert.match(text, /Catch-up refresh failed/);
  assert.match(text, /Offline Bearer \[redacted\] at \[path\]/);
  assert.match(text, /token=\[redacted\]/);
  assert.doesNotMatch(text, /synthetic12345|private|code=500|All caught up/);
  const retry = tree.find((node) => node.props?.accessibilityLabel === "Retry loading catch-up state");
  assert.equal(retry.props.disabled, false);
  const recovery = retry.props.onPress();
  const pending = render().find((node) => node.props?.accessibilityLabel === "Retry loading catch-up state");
  assert.equal(pending.props.disabled, true);
  assert.equal(await recovery, true);
  assert.equal(calls, 3);
  assert.equal(store.getSnapshot().loadError, null);
  assert.ok(!render().some((node) => node.props?.testID === "catchup-error-banner"));
});
