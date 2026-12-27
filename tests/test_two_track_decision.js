// diag count 8 test_two_track_decision.js temporary
for(const ev of ['uncaughtException','unhandledRejection'])process.on(ev,e=>{for(let i=0;i<8;i++)console.log('::error title=diagcount::x');process.exit(1);});
const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const path = require("node:path");

const cases = [
  {
    name: "double_convergence",
    role: "most_probable",
    event: { kind: "total", period: "ft", side: "over", line: 2.5 },
    field: { verdict: "APERTA_EQUILIBRATA", lambda_ft: 3, lambda_pt: 1.4,
      pt_share: 0.46, weaker_side_lambda: 1, symmetry_pt: 0.9, field_winner: "1",
      accreditation: { grade: "FORTE", score: 90 } },
    market: { verdict: "CONFERMA_GOL", favorite: { side: "1", odd: 1.7 },
      accreditation: { grade: "FORTE", score: 90 } }
  },
  {
    name: "market_precedence",
    role: "most_probable",
    event: { kind: "result", period: "ft", side: "1", line: null },
    field: { verdict: "APERTA_EQUILIBRATA", lambda_ft: 3, lambda_pt: 1.4,
      pt_share: 0.46, weaker_side_lambda: 1, symmetry_pt: 0.9, field_winner: "2",
      accreditation: { grade: "FORTE", score: 90 } },
    market: { verdict: "RIALZO_CHIUSURA", favorite: { side: "1", odd: 1.55 },
      accreditation: { grade: "FORTE", score: 90 } }
  },
  {
    name: "field_precedence_stable_market",
    role: "most_probable",
    event: { kind: "total", period: "ft", side: "over", line: 2.5 },
    field: { verdict: "APERTA_EQUILIBRATA", lambda_ft: 3, lambda_pt: 1.4,
      pt_share: 0.46, weaker_side_lambda: 1, symmetry_pt: 0.9, field_winner: "1",
      accreditation: { grade: "MEDIO", score: 55 } },
    market: { verdict: "NEUTRA", neutral_stable: true, favorite: { side: "1", odd: 1.7 },
      accreditation: { grade: "NEUTRO", score: 0 } }
  },
  {
    name: "honest_no_bet",
    role: "most_probable",
    event: { kind: "total", period: "ft", side: "over", line: 2.5 },
    field: { verdict: "NEUTRA", lambda_ft: 2.2, lambda_pt: 1, pt_share: 0.45,
      weaker_side_lambda: 1, symmetry_pt: 0.9, field_winner: null,
      accreditation: { grade: "NEUTRO", score: 0 } },
    market: { verdict: "NEUTRA", neutral_stable: true, favorite: { side: "1", odd: 1.7 },
      accreditation: { grade: "NEUTRO", score: 0 } }
  }
];

const probe = String.raw`import json, sys
from pathlib import Path
sys.path.insert(0, str(Path.cwd() / 'src'))
from two_track_decision import candidate_decision
cases = json.load(sys.stdin)
out = []
for case in cases:
    row = {'odd': 1.55 if case['name'] == 'market_precedence' else 1.90,
           'calibrated': .55, 'fair': .53, 'supported': True,
           'features': {'margin_pct': 5, 'oci': 10, 'persistence': .5,
                        'delta_pct': 0, 'opening_delta_pct': 0, 'net_delta_pct': 0},
           'quote_state': 'stable',
           'confirmation': {'label': None}}
    if case['name'] == 'field_precedence_stable_market':
        row['features']['oci'] = 0
    out.append({'name': case['name'],
                **candidate_decision(case['role'], case['event'], row, case['field'], case['market'])})
print(json.dumps(out))
`;

const executable = process.env.PYTHON || (process.platform === "win32" ? "python" : "python3");
const result = spawnSync(executable, ["-c", probe], {
  cwd: path.resolve(__dirname, ".."),
  input: JSON.stringify(cases),
  encoding: "utf8"
});
assert.equal(result.status, 0, result.stderr || "Python two-track probe failed");
const decisions = JSON.parse(result.stdout.trim());
assert.deepEqual(
  decisions.map(({ name, allowed, decision_basis }) => [name, allowed, decision_basis]),
  [
    ["double_convergence", true, "CONVERGENZA"],
    ["market_precedence", true, "PREVALENZA_MERCATO"],
    ["field_precedence_stable_market", true, "PREVALENZA_CAMPO"],
    ["honest_no_bet", false, "NO_BET"]
  ]
);
console.log("two-track decision routes: 4/4 passed");