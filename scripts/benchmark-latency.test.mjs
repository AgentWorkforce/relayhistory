import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import {
  aggregateRounds,
  baselinesFromReport,
  evaluateGate,
  mergeBaselines,
  renderMarkdown,
} from "./benchmark-latency-lib.mjs";
import { findLatencyExecutable, withNotifyDevDependency } from "./benchmark-latency.mjs";

const here = dirname(fileURLToPath(import.meta.url));

// p50 is half the p99 throughout, so a test can steer either.
const summary = (p99, extra = {}) => ({ n: 100, p50: p99 / 2, p90: p99 * 0.8, p99, max: p99 * 1.2, ...extra });

const thresholds = {
  policy: { maxRegression: 0.1, trackedMaxRegression: 0.25, regressionFloorMs: 0.05 },
  budgets: {
    "stages@30d.fs_event": { stage: "fs", p99Ms: 1.0, enforced: true },
    "stages@30d.ingest_hook": {
      stage: "txn",
      p99Ms: 1.5,
      enforced: false,
      known: { "linux-x64": { p50: 20, p99: 200 } },
    },
  },
  baselines: {
    "linux-x64": {
      measuredOn: { cpusSeen: ["test"] },
      metrics: { "stages@30d.fs_event": { p50: 0.1, p99: 0.2 } },
    },
  },
};

const report = (metrics, { base, cpu = "test" } = {}) => ({
  profile: "gate",
  rounds: 1,
  release: true,
  machine: { platform: "linux", arch: "x64", cpu, cores: 4 },
  runs: [{ phase: "stages", days: 30, result: { metrics }, ...(base ? { base: { metrics: base } } : {}) }],
});

// Every budgeted metric must be present, so a test that steers one gets a
// healthy value for the other.
const healthy = { fs_event: summary(0.1), ingest_hook: summary(30) };
const gate = (metrics, options, platform = "linux-x64", t = thresholds) =>
  evaluateGate(
    report({ ...healthy, ...metrics }, { ...options, base: options?.base && { ...healthy, ...options.base } }),
    t,
    platform,
  );
const status = (result, rule, id) =>
  result.checks.find((c) => c.rule === rule && (!id || c.id === id))?.status;

test("an enforced budget at or over its p99 fails", () => {
  const result = gate({ fs_event: summary(1.0) });
  assert.equal(result.passed, false);
  assert.equal(status(result, "budget"), "fail");
});

test("a budget enforced on a list of classes fails only on those", () => {
  const perPlatform = {
    ...thresholds,
    budgets: { "stages@30d.fs_event": { stage: "fs", p99Ms: 1.0, enforced: ["linux-x64"] } },
  };
  assert.equal(gate({ fs_event: summary(16) }, {}, "linux-x64", perPlatform).passed, false);
  const mac = gate({ fs_event: summary(16) }, {}, "darwin-arm64", perPlatform);
  assert.equal(mac.passed, true);
  assert.equal(status(mac, "budget"), "xfail");
});

test("an enforced stage: 10% plus the floor over the stored p99 fails without a base", () => {
  // 0.2 * 1.1 + 0.05 = 0.27
  assert.equal(gate({ fs_event: summary(0.27) }).passed, true);
  assert.equal(gate({ fs_event: summary(0.28) }).passed, false);
});

test("an enforced stage: against a base, the base decides and stored numbers only advise", () => {
  const slowRunner = gate({ fs_event: summary(0.5) }, { base: { fs_event: summary(0.48) } });
  assert.equal(slowRunner.passed, true, "a slower runner moved both sides");
  assert.equal(status(slowRunner, "vs stored p99"), "warn");
  const regressed = gate({ fs_event: summary(0.5) }, { base: { fs_event: summary(0.3) } });
  assert.equal(regressed.passed, false);
  assert.equal(status(regressed, "vs base p99"), "fail");
});

test("a tracked stage over budget is an expected failure, and stays green", () => {
  const result = gate({ ingest_hook: summary(40) });
  assert.equal(result.passed, true);
  assert.equal(status(result, "budget", "stages@30d.ingest_hook"), "xfail");
});

test("a tracked stage that meets its budget is flagged for enforcement", () => {
  const result = gate({ ingest_hook: summary(1.2) });
  assert.equal(status(result, "budget", "stages@30d.ingest_hook"), "xpass");
  assert.match(result.warnings.join("\n"), /stages@30d.ingest_hook is within its 1.5 ms budget/);
});

test("a tracked stage getting worse fails only when it is over both the base and its known number", () => {
  // known p50 20 -> 20 * 1.1 + 0.05 = 22.05; base p50 16 -> 16 * 1.25 + 0.05 = 20.05
  const base = { ingest_hook: summary(32) };
  // p50 21: over the base by > 25%, under the known number -> noise, not worse.
  const noise = gate({ ingest_hook: summary(42) }, { base });
  assert.equal(noise.passed, true);
  assert.equal(status(noise, "vs base p50"), "warn");
  // p50 23: over both -> worse.
  const worse = gate({ ingest_hook: summary(46) }, { base });
  assert.equal(worse.passed, false);
  assert.equal(status(worse, "vs base p50"), "fail");
  assert.equal(status(worse, "vs known p50"), "fail");
  // p50 23 against a base of 22: over the known number only -> a slower runner.
  assert.equal(gate({ ingest_hook: summary(46) }, { base: { ingest_hook: summary(44) } }).passed, true);
});

test("a tracked stage without an absolute ceiling still uses p50 for regressions", () => {
  // p99 400 against a known p99 of 200, p50 unchanged.
  assert.equal(gate({ ingest_hook: summary(400, { p50: 20 }) }).passed, true);
});

test("without a base, a tracked stage is held to its known number on a recorded CPU only", () => {
  assert.equal(gate({ ingest_hook: summary(46) }).passed, false);
  const otherCpu = gate({ ingest_hook: summary(46) }, { cpu: "other" });
  assert.equal(otherCpu.passed, true);
  assert.match(otherCpu.warnings[0], /is not one the linux-x64 baselines were recorded on/);
});

test("the regression floor grows to a share of the stage's budget", () => {
  const withShare = { ...thresholds, policy: { ...thresholds.policy, regressionFloorBudgetShare: 0.1 } };
  // fs_event budget 1.0 -> floor 0.1: 0.2 * 1.1 + 0.1 = 0.32
  assert.equal(gate({ fs_event: summary(0.32) }, {}, "linux-x64", withShare).passed, true);
  assert.equal(gate({ fs_event: summary(0.33) }, {}, "linux-x64", withShare).passed, false);
});

test("with neither a base nor stored numbers, only budgets are checked", () => {
  const result = gate({ fs_event: summary(0.5) }, {}, "darwin-arm64");
  assert.equal(result.passed, true);
  assert.deepEqual(result.checks.map((c) => c.rule), ["budget", "budget"]);
  assert.match(result.warnings[0], /only budgets are checked/);
});

test("a budgeted stage with no samples fails", () => {
  const result = gate({ fs_event: { n: 0 } });
  assert.equal(result.passed, false);
  assert.equal(status(result, "samples"), "fail");
});

test("a budgeted metric missing from a measured run fails; budgets of unmeasured runs do not", () => {
  const missing = evaluateGate(report({ fs_event: summary(0.1) }), thresholds, "linux-x64");
  assert.equal(missing.passed, false);
  assert.equal(missing.checks.find((c) => c.id === "stages@30d.ingest_hook").rule, "samples");
  const otherRun = { ...report({}), runs: [{ phase: "e2e", days: 30, result: { metrics: {} } }] };
  assert.equal(evaluateGate(otherRun, thresholds, "linux-x64").passed, true);
});

test("rounds fold to the median percentile, keeping the worst round visible", () => {
  const folded = aggregateRounds([
    { phase: "stages", metrics: { x: summary(1) } },
    { phase: "stages", metrics: { x: summary(9) } },
    { phase: "stages", metrics: { x: summary(2) } },
  ]);
  assert.equal(folded.metrics.x.p99, 2);
  assert.equal(folded.metrics.x.worstP99, 9);
  assert.equal(folded.metrics.x.worstP50, 4.5);
  assert.equal(folded.metrics.x.rounds, 3);
  assert.equal(folded.phase, "stages");
});

test("recording splits enforced baselines from tracked known numbers, worst round, rounded up", () => {
  const recorded = baselinesFromReport(
    report({
      fs_event: summary(0.2, { worstP50: 0.12, worstP99: 0.2341 }),
      ingest_hook: summary(30),
      open_db: summary(4),
    }),
    thresholds.budgets,
    "linux-x64",
  );
  assert.deepEqual(recorded.baselines, { "stages@30d.fs_event": { p50: 0.12, p99: 0.235 } });
  assert.deepEqual(recorded.known, { "stages@30d.ingest_hook": { p50: 15, p99: 30 } });
  const merged = mergeBaselines({ "stages@30d.fs_event": { p50: 0.1, p99: 0.3 } }, recorded.baselines);
  assert.deepEqual(merged["stages@30d.fs_event"], { p50: 0.12, p99: 0.3 });
});

test("the markdown names every metric, the known-over-budget list and the verdict", () => {
  const r = report({ fs_event: summary(0.2), ingest_hook: summary(19) });
  const text = renderMarkdown(r, evaluateGate(r, thresholds, "linux-x64"), thresholds);
  assert.match(text, /`stages@30d.fs_event`/);
  assert.match(text, /1\.500 \(tracked\)/);
  assert.match(text, /Known over budget on linux-x64/);
  assert.match(text, /\| txn \| `stages@30d.ingest_hook` \| 1\.500 \| 20\.000 \| 200\.000 \| 9\.500 \| 19\.000 \|/);
  assert.match(text, /\*\*Gate: pass\*\*/);
});

test("the harness executable is found in cargo's message stream", () => {
  const stdout = [
    "not json",
    JSON.stringify({ reason: "compiler-artifact", target: { name: "sync_bench" }, executable: "/a" }),
    JSON.stringify({ reason: "compiler-artifact", target: { name: "latency_bench" }, executable: "/b" }),
  ].join("\n");
  assert.equal(findLatencyExecutable(stdout), "/b");
});

test("a base manifest gains the harness's notify dev-dependency exactly once", () => {
  const without = '[package]\nname = "x"\n\n[dev-dependencies]\nlibc = "0.2"\n';
  const once = withNotifyDevDependency(without);
  assert.match(once, /\[dev-dependencies\]\nnotify = /);
  assert.equal(withNotifyDevDependency(once), once);
  assert.match(withNotifyDevDependency('[package]\nname = "x"\n'), /\[dev-dependencies\]\nnotify = /);
});

const real = JSON.parse(readFileSync(join(here, "latency-thresholds.json"), "utf8"));

test("every budget names a run the gate profile measures, and every tracked one has known numbers", () => {
  const runs = new Set(real.profiles.gate.runs.map((run) => `${run.phase}@${run.days}d`));
  for (const [id, budget] of Object.entries(real.budgets)) {
    assert.ok(runs.has(id.split(".")[0]), `${id} is not measured by the gate profile`);
    for (const platform of ["linux-x64", "darwin-arm64"]) {
      const enforced = Array.isArray(budget.enforced) ? budget.enforced.includes(platform) : budget.enforced;
      if (!enforced) assert.ok(budget.known?.[platform], `${id} is tracked on ${platform} with no known numbers`);
    }
  }
});

function gateReport(cpu = "Apple M1 (Virtual)") {
  const r = report({}, { cpu });
  r.runs = real.profiles.gate.runs.map((run) => {
    const metrics = {};
    for (const id of Object.keys(real.budgets)) {
      const [prefix, name] = id.split(".");
      if (prefix === `${run.phase}@${run.days}d`) metrics[name] = summary(0.1);
    }
    if (run.phase === "stages") {
      metrics.capture_path_retained = summary(38.218, { p50: 14.028 });
      metrics.open_db = summary(12.63, { p50: 7.853 });
    }
    if (run.phase === "e2e") metrics.e2e_visible = summary(76.144, { p50: 36.889 });
    return { ...run, result: { metrics } };
  });
  return r;
}

test("9,999 ms fails each real latency limit independently, even on an unknown CPU", () => {
  for (const cpu of ["Apple M1 (Virtual)", "unrecorded"]) {
    const r = gateReport(cpu);
    const evaluate = () => evaluateGate(r, real, "darwin-arm64");
    const initial = evaluate();
    assert.equal(initial.passed, true);
    assert.equal(status(initial, "budget", "e2e@30d.e2e_visible"), "xfail");
    assert.equal(real.budgets["e2e@30d.e2e_visible"].p99Ms, 5);
    for (const [phase, name, fields] of [
      ["e2e", "e2e_visible", ["p99", "max"]],
      ["stages", "capture_path_retained", ["p50", "p99", "max"]],
      ["stages", "open_db", ["p50", "p99", "max"]],
    ]) {
      const sample = r.runs.find((run) => run.phase === phase).result.metrics[name];
      for (const field of fields) {
        const previous = sample[field];
        sample[field] = 9_999;
        const result = evaluate();
        const rule = field === "p99" && phase === "stages" ? "budget" : `absolute ${field}`;
        assert.equal(result.passed, false);
        assert.equal(status(result, rule, `${phase}@30d.${name}`), "fail");
        sample[field] = previous;
      }
    }
  }
});

test("required phases, metrics, fields and individual rounds cannot disappear", () => {
  const evaluate = (r) => evaluateGate(r, real, "darwin-arm64").passed;
  for (const run of real.profiles.gate.runs) {
    const r = gateReport();
    r.runs = r.runs.filter((item) => item.phase !== run.phase || item.days !== run.days);
    assert.equal(evaluate(r), false);
  }
  for (const id of Object.keys(real.budgets)) {
    const r = gateReport();
    const [prefix, name] = id.split(".");
    const { metrics } = r.runs.find((run) => `${run.phase}@${run.days}d` === prefix).result;
    delete metrics[name];
    assert.equal(evaluate(r), false, id);
  }
  for (const bad of [{ p50: null }, { p99: NaN }, { max: undefined }, { n: 0 }]) {
    assert.equal(gate({ ingest_hook: summary(30, bad) }).passed, false);
  }
  const missingBase = report(healthy, { base: { fs_event: healthy.fs_event } });
  assert.equal(evaluateGate(missingBase, thresholds, "linux-x64").passed, false);
  const partial = aggregateRounds([{ metrics: healthy }, { metrics: { fs_event: summary(0.1) } }]);
  const twoRounds = { ...report(partial.metrics), rounds: 2 };
  const result = evaluateGate(twoRounds, thresholds, "linux-x64");
  assert.deepEqual(result.checks.filter((c) => c.status === "fail").map((c) => c.id), ["stages@30d.ingest_hook"]);
});

test("a single slow sample at the ceiling fails across rounds even without a base", () => {
  const r = gateReport();
  const run = r.runs.find((item) => item.phase === "e2e");
  const round = (max) => ({ metrics: { e2e_visible: summary(15, { max }) } });
  run.result = aggregateRounds([round(20), round(750), round(20)]);
  r.rounds = 3;
  for (const item of r.runs) {
    if (item !== run) item.result = aggregateRounds(Array(3).fill(item.result));
  }
  const result = evaluateGate(r, real, "darwin-arm64");
  assert.deepEqual(result.checks.filter((c) => c.status === "fail").map((c) => c.rule), ["absolute max"]);
});

test("Linux release measurements pass and tighter Linux limits apply even on unfamiliar CPUs", () => {
  const r = gateReport("unrecorded");
  const stages = r.runs.find((run) => run.phase === "stages").result.metrics;
  stages.open_db = summary(3.581, { p50: 3.479 });
  stages.capture_path_retained = summary(11.481, { p50: 8.130 });
  const e2e = r.runs.find((run) => run.phase === "e2e").result.metrics;
  e2e.e2e_visible = summary(14.636, { p50: 10.765 });
  assert.equal(evaluateGate(r, real, "linux-x64").passed, true);
  e2e.e2e_visible = summary(50);
  stages.open_db = summary(10);
  stages.capture_path_retained = summary(35, { p50: 8 });
  const failed = evaluateGate(r, real, "linux-x64").checks.filter((c) => c.status === "fail");
  assert.deepEqual(failed.map((c) => c.id).sort(), [
    "e2e@30d.e2e_visible", "stages@30d.capture_path_retained", "stages@30d.open_db",
  ]);
});

test("hard-ceiling stages allow noisy sub-ceiling p99 when p50 is stable, and still fail p99/max/p50 breaches", () => {
  const baseReport = gateReport();
  const r = gateReport();
  for (let i = 0; i < r.runs.length; i += 1) {
    r.runs[i].base = { metrics: { ...baseReport.runs[i].result.metrics } };
  }
  const stages = r.runs.find((run) => run.phase === "stages");
  // Stable p50 with variable sub-ceiling p99 (macOS WAL-checkpoint tail, e.g. 26 ms open_db and 109 ms retained).
  stages.result.metrics.open_db = summary(26, { p50: 7.9, max: 120 });
  stages.result.metrics.capture_path_retained = summary(109, { p50: 14.2, max: 300 });
  const noisyButHealthy = evaluateGate(r, real, "darwin-arm64");
  assert.equal(noisyButHealthy.passed, true);
  assert.equal(status(noisyButHealthy, "vs base p50", "stages@30d.open_db"), "ok");
  assert.equal(status(noisyButHealthy, "vs base p50", "stages@30d.capture_path_retained"), "ok");

  // Genuine p99 ceiling breach still fails.
  stages.result.metrics.capture_path_retained = summary(150, { p50: 14.2, max: 300 });
  const p99Breach = evaluateGate(r, real, "darwin-arm64");
  assert.equal(p99Breach.passed, false);
  assert.equal(status(p99Breach, "budget", "stages@30d.capture_path_retained"), "fail");

  // Genuine max ceiling breach still fails.
  stages.result.metrics.capture_path_retained = summary(109, { p50: 14.2, max: 500 });
  const maxBreach = evaluateGate(r, real, "darwin-arm64");
  assert.equal(maxBreach.passed, false);
  assert.equal(status(maxBreach, "absolute max", "stages@30d.capture_path_retained"), "fail");

  // Genuine p50 regression against base still fails (7.853 * 1.1 + 3.0 = 11.638).
  stages.result.metrics.capture_path_retained = summary(109, { p50: 14.2, max: 300 });
  stages.result.metrics.open_db = summary(20, { p50: 12.5, max: 80 });
  const p50Regressed = evaluateGate(r, real, "darwin-arm64");
  assert.equal(p50Regressed.passed, false);
  assert.equal(status(p50Regressed, "vs base p50", "stages@30d.open_db"), "fail");
});
