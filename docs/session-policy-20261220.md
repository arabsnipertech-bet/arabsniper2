# Sessione giornaliera — design Bruno 20/12/2026

Policy: `SESSIONE_GIORNALIERA_20261220_V2` (V1 same day, superseded below) (`src/session_policy.py`, parity in
`workers/live-scores/proximity.mjs`). Single visible judge for Fast and the
proximity Worker; parity is covered by `tests/test_session_policy.py` and
`tests/test_dynamic_prematch.mjs`.

## Goal

Most probable choices of the day's session, by kickoff time, to build a
single/double/multiple. Not long-period fair/ROI: unplayed picks stay out of
every count, no obligatory time band. V2: every sensible quote gets a proposal (BLU without a proven relation); NO BET only with no sensible binary quote.

## Rules

- Every available API quote per match is read. Probability shown = same-book
  fair probability (executable odd cleaned of the book margin).
- Priority groups: 1 Over PT/ST, 2 GG PT/ST, 3 1X2, 4 combo, 5 other binary
  markets (only above a weak/NO BET slot, never above Gold/Platinum).
- Inside a group: highest fair probability with executable odd 1.70–5.00; a
  candidate carrying a proven relation is preferred inside its group.
- Three coherent selections per match (one scoreline settles all three),
  coherent alternatives below, discarded candidates recorded with reasons.
- Only binary markets are selectable: Asian/handicap/DNB fair is not a pure
  win probability (push/half settlement) and is not comparable in a multiple.
- Margin above 8% is discarded; strong contrary movement (fair −1pp or more)
  vetoes every promotion.

## Gold / Platinum: proven specific relations only

- GOLD = one relation, PLATINUM = two or more independent relations.
- `favorita_vulnerabile`: home favourite 1.35–1.70 dropping strongly (1X2
  fair +1.0pp or more) with a vulnerable defence / away side able to score,
  for goal markets. Historic replay ROI +29%, GG PT +88.9% (`two_engines.py`).
- `pt_volatilita`: both teams scoreless in their last PT match(es) with a
  prolific PT peak, PT margin ≤ 7%. No lambda floor (it strangles teams
  selected for peak+drought, 19/12). Historic study 42 cases, 50.0% at 2.54,
  ROI +27.3% (18/12/2026).
- `prezzo_movimento`: coherent price and movement as ONE market relation
  (verified fair movement ≥ +0.5pp, margin ≤ 6.5%, no reversal). Price and
  movement never count twice.
- Generic statistics, Campo above fair, convergence and OCI never promote:
  history showed they do not discriminate. Campo is recorded for audit only.

## Simulation before merge (board of 20–21/12/2026, movement approximated)

- 20/12, 92 matches: 2 Platinum, 25 Gold, 65 NO BET; selections 2 Platinum /
  35 Gold / 211 weak (weak shown labelled, never counted as played).
  Mix led by GG ST, Over 1,5 ST/PT, 1/2 FT, GG PT; group 5 entered 5 times,
  always replacing a weak slot.
- 21/12, 13 matches: 1 Gold, 12 NO BET early in the day (verified movement
  in the real judge adds candidates the approximation cannot see).
- First version with a lambda floor and edge ≥ 0.95 emptied the board
  (8 Gold, PT Volatilità never fired): thresholds above are the coherent
  correction, recorded here.

## Recording and rollback

- Noon board records the session selections/alternatives/discarded and
  Gold/Platinum/NO BET counts for prospective measurement.
- Homepage, Stripe, auth and the production Telegram token are untouched.
  The Triad remains recorded underneath for audit/homepage; the Gold card
  shows only the session selections.
- Rollback: revert this PR. The previous interceptor judge
  (`src/interceptor.py`, V8) is still in the tree.

## V2 — Blu / Studio / Osservazione (Bruno, 20/12/2026 later)

- Selections without a proven relation are **BLU**: always the best
  coherent proposal in group order, evaluable by the user, never promoted
  into the automatic Singola/Doppia/Multipla (Gold/Platinum only) and
  never counted as played.
- Alternatives without a relation: first **STUDIO**, then
  **OSSERVAZIONE**; alternatives with a relation keep GOLD/PLATINUM.
- Match level: PLATINUM / GOLD / BLU. **NO BET only** when no sensible
  binary quote exists (odd 1.70–5.00, verifiable same-book fair, margin
  in cap). Group-5 markets fill an empty slot as Blu; with a relation
  they still replace a Blu slot, never a Gold/Platinum one.
- Combo Over 0,5 PT + Over 0,5 ST (`halves_total` .5/.5, group combo)
  has a specific margin cap of **10.5%**; every other market stays 8%.
- UI: clear ◆ BLU / ◇ STUDIO / ○ OSSERVAZIONE badges, "Valuta: Da
  valutare (Blu)" instead of a play hint, loading bar and
  Terminate/Live/Da iniziare unchanged.
- Noon board counts BLU matches/selections and Studio/Osservazione
  alternatives for prospective measurement.
- Rollback: revert this PR (back to V1 motivated NO BET).

## VINTA / PERSA visibility + relation evidence (21/12/2026)

- Gold card: every session selection and alternative shows ✓ VINTA
  (green) or ✕ PERSA (red) as a large high-contrast badge, the selection
  row is outlined in the same colour, and the card header summarises
  "✓ n VINTE / ✕ n PERSE". Alternatives are list rows with their own
  badge (previously plain text with no outcome). The session badge
  previously had no green/red at all: the colour rules were scoped to
  the old Triad/ranked panes only.
- Live: an outcome already decided by the current score shows at once
  (Over/GG threshold reached = VINTA; Under/GG-No already broken, or a
  combo first half failed = PERSA). Undecided stays "Esito in attesa";
  a VAR correction flips the badge back on the next live refresh.
  Loading bar and Terminate/Live/Da iniziare are unchanged.
- Evidence preparation, recording only: the prospective export now
  settles the frozen session selections/alternatives once per fixture
  (`auditor/triad_studies.py: session_studies/session_summaries`,
  manifest key `session_studies`), aggregated by slot, level
  (PLATINUM/GOLD/BLU/STUDIO/OSSERVAZIONE), each relation
  (`favorita_vulnerabile`, `pt_volatilita`, `prezzo_movimento`),
  relation count and combo/combo-0,5. This changes no selection.
- No promotion without data: relations/levels/combo stay exactly as
  defined above until settled prospective cases, split in two halves,
  show a relation separating winners from losers inside its odds band.
  Blu/Studio/Osservazione are never counted as played; ROI in the
  export is descriptive only, the product is judged on the played
  single/double/multiple of the session.

## Shadow evidence regulation (21/12/2026, after Blu/combo analysis)

Clean regulation, recording only. **No Gold promotion** and **no visible
selection changes**: levels, relations, group priority, Blu/Studio/
Osservazione and the automatic Singola/Doppia/Multipla are exactly as
above; the combo Over 0,5 PT + Over 0,5 ST stays the reserved alternative
it already was. Visible policy stays `SESSIONE_GIORNALIERA_20261220_V2`;
the shadow block is versioned `SHADOW_EVIDENZA_20261221_V1`
(`session.shadow`, parity Fast Python / proximity Worker).

- **Shadow A — fair order, relation tie-break 2pp.** Same groups,
  coherence and group-5 rule as the visible pick, but inside a group the
  highest fair probability orders first and a proven relation only breaks
  the tie within 2pp (adjusted fair = fair + 2pp with a relation,
  relation first on an exact tie). Recorded per match with
  `differs_from_visible`, so A vs visible isolates the ordering alone:
  today a relation far below the best fair still takes the visible slot.
- **Shadow B — combo fair ≥ 48%, odd ≤ 1.95.** The Over 0,5 PT + Over
  0,5 ST combo inside those bounds is recorded as its own prospective
  arm, with the visible slot it already occupies (`selection` or
  `alternative`). Outside either bound there is no B arm. B promotes
  nothing: a relation-free combo stays Blu/Studio/Osservazione visible.
- **Prospective tags `prezzo_movimento` / `pt_volatilita`.** Every
  recorded candidate carries `tags`; a tag survives a contrary-movement
  veto (relations empty, level Blu) so tag evidence settles separately
  from the level it did or did not earn.
- **`favorita_vulnerabile` by unique fixtures.** The relation fires on
  correlated slots of one match, so the prospective summary counts it
  once per fixture (`session/relation/favorita_vulnerabile/partite_uniche`,
  first visible entry) beside the slot counts; the noon board counts
  `favorita_vulnerabile_fixtures` the same way.

Settlement: `auditor/triad_studies.py` settles shadow A/B beside the
visible selections/alternatives (`session/shadow_a`, `session/shadow_b`,
tag labels `session/<slot>/tag/<id>`), once per fixture. Noon counts add
shadow A selections/differs, shadow B fixtures/visible-alternative, tag
counts and shadow versions. Promotion of any arm/tag/relation still
needs settled prospective cases separating winners from losers in both
halves; until then nothing here feeds back into selection.
Homepage/Stripe/auth/production token untouched. Rollback: revert this PR
(shadow recording disappears, visible judge identical).
