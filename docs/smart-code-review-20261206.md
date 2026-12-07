# Smart code review — structure, duplication, dead code, control design (2026-12-06)

Scope: `Beta` working tree (HEAD `ec2c01f4`, 2 commits ahead of `origin/Beta`), files
`adapter/outboundgroup/smart*.go`, `component/smart/**`, `component/profile/cachefile/smart.go`.
Read-only review; no code was changed.

Baseline checks run for this review:

- `go test -tags with_gvisor -count=1 ./component/smart/... ./adapter/outboundgroup/` — pass.
- `go vet -tags with_gvisor ./component/smart/... ./adapter/outboundgroup/` — one finding,
  `component/smart/stats.go:2024` copies a lock (`HostStatus` contains `sync.Once`) into
  `json.Marshal`. It is inside `RemoveNodesData`, which is dead code (§2).
- Not run: `-race`, `advanced-web-loading-bench`. Every behaviour change proposed below must be
  benchmarked per AGENTS.md before it lands.

Severity tags: **[behaviour]** changes what Smart routes or learns today; **[dead]** unreachable;
**[dup]** duplicated or overlapping design; **[complexity]** code or guards that can't fire or
don't pay for themselves.

---

## 1. Control-loop defects [behaviour]

### F1. The switching threshold (hysteresis) protects the label, not where traffic goes

- `smartBestProxyFreshness = 1s` (`smart_route.go:28`). `serialTcpConn` (`smart_route.go:194`)
  anchors the best only if it was *evaluated* within the last second. Most calls refresh only
  `lastUsed`, not `tcpEvaluatedAt` (`SetTCPProbedPreserveEvaluation`, `route_table.go:530`).
- After 1 s, the stale-rerank path ranks **all** candidates by score, including the incumbent,
  and races `ordered[0]`. The winner carries the request. The incumbent keeps only the *label*
  until `PromoteConnectionScore` passes its 5 % margin at close (`score_promotion.go:18`).
- Consequence: the actuator is greedy argmax on point estimates whenever requests arrive more
  than 1 s apart. The 5 % margin, the bump on every change (`bestGeneration`) and the doubt lease
  all apply to a label that traffic largely ignores. Two proxies with near-equal scores can
  alternate. Because only the served proxy's estimate moves, the system can also lock in on one
  proxy (the classic greedy-bandit failure).
- Fix direction: apply the margin where traffic is decided — race the incumbent first unless a
  challenger exceeds it by a margin — or make this explicit in the policy (§5).

### F2. A performance doubt is stored as an "HTTP refusal" host block

- `disableDoubtNode` (`smart_doubt.go:45`) calls `markNodeFailure(..., blockCodeAnswer=2, 5m)`.
  Code 2 is the HTTP-answer code. In `UpdateHostStatus` (`stats.go:1410`), code 2 with a TTL
  uses `escalatingHostTTL` (`stats.go:1622`): 5 min → 15 min → 1 h → 4 h → 24 h. The count resets
  only after the *host* (any node) has had no failures for 4 h (`hostStatusRetryAfter`).
- Three wrong couplings follow:
  1. Repeated latency doubts escalate to day-long exclusions. Yet `doubt.go:10` says doubt
     "never marks a node unhealthy".
  2. The block is lifted by `checkHostStatus` probing `/robots.txt`. That is a *reachability*
     sensor and says nothing about the TTFB or throughput that caused the doubt.
  3. While blocked, `nodeBlocked` (`smart_doubt.go:52`) stops all learning for that node, so
     its estimate stays frozen at the degraded value.
- IP-only targets skip it entirely (`UpdateHostStatus` returns early without a routing host), so
  the doubt action behaves differently for domains and IPs.

### F3. UDP writes into TCP's quality state

- `dialUDPAndWrap` (`smart_route.go:1045`) calls `UpdateLatency` with the `ListenPacketContext`
  time. For most protocols that is local socket setup (≈0–1 ms). It goes into the *same* `Latency`
  EMA that `RankByScore` uses to order cold TCP candidates and to prune them
  (`cell.Latency > minTTFB`, `route_table.go:1318`). UDP use therefore makes a proxy look
  artificially fast to TCP and protects it from pruning.
- It also calls `IncrementUseCount`, which subtracts 0.2 from `FailedCount`. That contradicts
  `docs/smart-failure-confirmation.md` ("UDP socket creation success itself is not connectivity
  evidence").
- Fix direction: give UDP its own state (separate fields or a per-protocol cell), or record
  nothing except the UDP best.

### F4. Estimates never age; uncertainty is not tracked

- Every quality field is a fixed-gain EMA with no timestamp or variance (`route_table.go:626`).
  A proxy that is not served keeps its last value indefinitely, and it is persisted across
  restarts. Only `FailedCount` decays (`DecayFailedCounts`).
- Six separate schedulers make up for the missing uncertainty: cold trials (2), roll cadence
  5/2/25, the doubt trial lease 30 s, the 5 s doubt retry gap, a group budget of 4 per 30 s, and
  a 30 s challenger cooldown, plus the risk gate in `explorationWorthRisk`
  (`smart_exploration.go:134`). These are hand-tuned substitutes for "information value grows
  with uncertainty, and uncertainty grows with age".

### F5. The doubt-specific promotion and download-protection paths are dead

- `evaluateDoubtTTFB`, `evaluateDoubtDownload` (`smart_doubt.go:20,30`),
  `recordExplorationOutcome` (`smart_exploration.go:333`), `PromoteDoubtBest`,
  `AllowTTFBPromotion` (`doubt.go:182,212`) and `PromoteTCPBestIfCurrent` have no production
  callers.
- `downloadPreferredUntil` is set **only** in `PromoteDoubtBest` (`doubt.go:189`), so in
  production:
  - `downloadPreferenceActive` is always false;
  - `DownloadBestToRetain` always returns `""`, so the retention branch in `rankCandidates`
    (`smart_route.go:260`) never runs;
  - `Doubt.DownloadValidated` is always false.
- The 5-minute "download-promoted Best keeps a utilisation hold" behaviour in
  `docs/smart-doubt.md` is therefore inactive. Either delete it with the rest of the dead code
  or wire it back deliberately. Its tests (`smart_doubt_test.go`) currently test code that never
  runs in production.

---

## 2. Dead code [dead]

Method: a transitive scan of every `func` declaration in production code (non-test, comment
references excluded), repeatedly removing functions whose only callers are already dead.
Candidates were spot-checked by grep. Name collisions can hide more, so this is a lower bound.
Result: **≈3,150 lines** in Smart files.

| Area | Lines | What |
|---|---:|---|
| `component/smart/stats.go` | ~1,280 | Legacy stats/weight/prefetch layer: `AtomicStatsRecord` API, `GetNodeWeightRanking*`, `GetBestProxyForTarget`, `GetActiveTargets`, `RunPrefetch` (226), `RemoveNodesData` (238), `CleanupOldRecords` (141), `GetAll*`, `GetBlockedNodes`, `GetNodeStates`, `GetStatsForTarget`, sharded locks |
| `component/smart/lightgbm/` | ~860 | Model, features, transforms, collector. Only `GetModelDownloadURL`/`LgbmUrl`/`SetLgbmUrl`/`ReloadModel` (config and updater) are reachable. AGENTS.md: Beta does not use LightGBM |
| `component/smart/weight.go` | ~310 | `CalculateWeight` and scene/traffic factors; only callers are in dead lightgbm |
| `component/smart/memory.go` | ~270 | Prefetch/unwrap caches, `UpdateBlockedNodesCache`, `AdjustCacheParameters` |
| `component/smart/common.go` | ~115 | `GetTimeDecayWithCache`, `GetSystemMemoryUsage`, `removeNodesFromQueue`, `FlushByGroup`, `IsDBAvailable`, `CdnASNs` (only read by dead code) |
| `component/smart/route_table.go` | ~155 | `IsTCPProbed`, `SetBestProxy`, `SetBestProxyAndTCPProbedPreserveEvaluation`, `PromoteTCPBestIfCurrent`, `summarizeValues`, `RouteFamilyTTFBProxyCount`, `TouchRow`, `SetProxyAttrs`, `ProxyAttrsSnapshot`, `DebugDumpRow` |
| `component/smart/cachefile.go` | ~70 | `DBBatchPutItem`, `scanRouteRecords`, `WalkRouteCells`, `LoadRouteRows` |
| doubt / exploration | ~70 | F5 list |
| misc | ~40 | `GetConfigFilename`, `DomainAvoidance.Suppressed`, `storeExitState`, `tcpstats.TotalSent/TotalRetrans/GetTCPStats` |

Notes:

- No test references the legacy stats/weight/prefetch functions, so deleting them breaks no
  tests.
- Alpha still uses this layer (Alpha `smart.go` is 2,571 lines and calls `CalculateWeight`,
  `RunPrefetch`, …). Beta's copies already differ (Beta `stats.go` 2,198 vs Alpha 2,032 lines;
  `memory.go` exists only in Beta), so keeping them does not make merges cheaper. Future Alpha
  edits to these files resolve as "keep deleted".
- Keep the LightGBM *config surface* (`lgbm-url`, the updater) only if config compatibility is
  required. Otherwise turn it into a no-op stub.

### Write-only state (also dead in effect)

- `domainCell.tcpProbed`: written from ~10 sites (`SetTCPProbed*`, `MarkFailed`, restore). It
  is read only by persistence and the REST snapshot; no routing decision uses it.
  `SetTCPProbedPreserveEvaluation` (`smart_route.go:347,349,620,622`) is therefore effectively
  "touch `lastUsed`".
- `RouteTable.proxyAttrs`: written every minute by `AggregateByProxy` (`proxy_agg.go:149`) and
  read only by dead `ProxyAttrsSnapshot`. Writing it is the only reason `AggregateByProxy` (1-min
  task plus REST) takes the table's **exclusive** lock, which blocks routing for the duration.

---

## 3. Duplication and overlapping design [dup]

### D1. Six places pick a proxy, with different policies

| Path | Policy |
|---|---|
| `planBusinessExploration` → `initial` (no best) | rank → serial dial of #1, then fall into `routeWithoutExploration` |
| `routeWithoutExploration` (`smart_route.go:160`) | best alive → `serialTcpConn`; else serial loop over the ranking (**no race**) |
| `serialTcpConn` fresh branch | best + staggered race, async drain |
| `serialTcpConn` stale branch | full rerank + staggered race, sync drain, "recheck" semantics |
| `Unwrap` (`smart.go:193`) | its own copy of rank-by-score; ignores download retention and exploration |
| `udpRoute` | best, then `PreRankLatency` serial loop |

Same question ("which proxy for this request?"), five ranking copies, two dial strategies.
`routeWithoutExploration` reads `GetBestProxy` twice (`smart_route.go:161-162`) and can rank the
same set twice when `serialTcpConn` returns `(nil, nil)`.

### D2. Seven writers of `tcpBestProxy`

`SetBestProxyAndTCPProbed` (race winner with no best; **also manual-select `dialAndWrap`**, so
a manual selection overwrites learned state), `PromoteTCPBestAfterFallback` (race fallback,
business dial), `PromoteConnectionScore`, `MarkFailed` (clear), `RemoveProxy`, `RestoreRowMeta`,
plus the dead `PromoteDoubtBest`/`PromoteTCPBestIfCurrent`/`SetBestProxy`. Each writer has its
own guard (incumbent check, generation check, allow-empty). There is no single place that states
when Best changes.

### D3. Three estimators of the same TTFB signal

1. `proxyCell.TTFB`/`Jitter`: EMA α=0.2 (α=1/3 for exploration).
2. `qualityDoubt.reference`/`deviation`/`recent` (`doubt.go:26`): another EMA α=0.2 of the
   *same* first-read samples, plus its own freeze rule.
3. `ExplorationRegretMean`/`M2`: Welford running mean and variance with infinite memory (never
   decays and is not persisted), which conflicts with the stationarity assumptions of 1 and 2.

The neighbour prior (`similarTTFBPriorLocked`) is a fourth view, derived from 1.

### D4. Seven channels for "proxy P is bad for target T"

| Channel | Scope | Store | Decay |
|---|---|---|---|
| `FailedCount` | (root, bucket, proxy) | route table, persisted | −0.2 per success, −0.1 per 10 min |
| HostStatus code 2 (HTTP answer **and** doubt) | full host | bbolt queue | escalating TTL, probe recovery |
| HostStatus code 7 (stalled) | full host | bbolt | 2 min |
| HostStatus code 8 (retransmission) | full host | bbolt | escalating from 15 min |
| `DomainAvoidance` | subtree × proxy | memory | own TTL + trial lease |
| `ExitWatcher` suspects | host × region/ASN class | memory + NodeState | 30 min + 6 h half-open |
| `explorationRoutes.tried/doubtTried` | route | memory | cooldown 30 s |

Plus the pending-failure buffer and loss strikes in `smartFailureTracker`. Each has its own
TTL, escalation and recovery logic. `DomainAvoidance.Admit` (`domain_avoid.go:160`) also takes
`ExitWatcher.regions.mu` while holding its own lock, coupling the two modules through lock
ordering.

### D5. Smaller duplicates

- `SimilarFailedCount` vs `similarTTFBPriorLocked` (`route_table.go:865,911`): identical
  "walk `nearby`, weight, collect up to 8" loop. `ExpectedRouteFutureRequests` vs
  `ExpectedFutureRequests` (`route_table.go:998,1023`): the same rate estimate over a cell vs a
  neighbourhood. `summarizeValues` is a dead third copy of the prior statistics.
- `routeWithBusinessExploration` (`smart_route.go:82`): the `initial` and `challenger` branches
  are the same dial → release → filter remaining → `routeWithoutExploration` block.
- `dialBusinessRoute` (`smart_route.go:611`): both branches call
  `SetTCPProbedPreserveEvaluation`.
- `orderByNames` vs `orderByNamesFrom`; `lastDelayOf` vs `explorationURLTestDelay` (different
  "unknown" sentinels: 0/0xffff vs 65535).
- `raceAndWrap` → `raceAndWrapRecheck` → `raceAndWrapPolicy` → `raceStaggered`: four layers for
  one race with two flags.

---

## 4. Guards that never fire, and other unneeded complexity [complexity]

- `raceStaggered` nil-conn check (`smart_route.go:485`): its only `dial` is `dialTCP`, which
  already converts nil-conn into an error (`smart_route.go:567`).
- `raceStaggered`'s `onFail` parameter: always `nil`.
- Host-status codes 1/3/4/6 and the host-wide `Blocked` state: Beta writes only codes 0, 2, 7
  and 8 (`smart_response.go:21`, `smart_failure.go:143,184`). `countsTowardBlock`
  (`stats.go:1243`) counts only 3/4/6, so `blocked` is always false on Beta-written state. The
  strike, code-3 and permanent-code-1 branches of the ~300-line `UpdateHostStatus`, the
  `(blocked && code != 1)` filters in `responseCandidates`, and `nodeBlocked`'s
  `(!blocked || code == 1)` can only be reached from a DB written by an Alpha binary.
  `nodeBlocked` reduces to `code != 0`. **Keep these anyway**: `UpdateHostStatus` is a ported
  Alpha design, and AGENTS.md requires syncing Alpha updates for shared designs. Pruning branches
  would make every future merge harder and gain nothing (see §5, rule R3).
- `Smart.selected` is read and written without synchronisation (`ForceSet`, `Now`, ~22 reads).
  This pattern is inherited from upstream `Selector`; low priority, but it is a data race under
  `-race` if the API changes the selection mid-dial.
- The `smartTraceWindow` TTFB and speed slices grow unbounded within each 5-minute window
  (memory proportional to connections per 5 min).

---


## 5. Redesign by leverage point

This section replaces the first draft's "rewrite into five modules" plan. Three inputs changed it:

- **Leverage points (Meadows).** Interventions differ in power. Goal and rules sit near the top;
  information flows and feedback loops in the middle; parameters at the bottom. Choose the
  level first, then the change.
- **Systems engineering.** Each phase needs a stated requirement, an interface boundary, and a
  verification plan covering the whole chain (candidate → ranking → dial → feedback → completion
  time), not just unit tests.
- **Gall's law plus your own ablation record.** A working complex system evolves from a working
  simpler one. In October, three mechanisms that each looked neutral when removed alone
  regressed 2.6% when removed together. Wholesale replacement of tuned structure is exactly
  that risk at larger scale.

### 5.1 Where each finding sits

| Level | What it means for Smart | Findings | Cost to change |
|---|---|---|---|
| 3 Goal | The declared goal is shortest completion time (your OPT definition). The code's objective is `calculateScore`: a reciprocal of first-read time plus a saturating peak speed. Its first-read "TTFB" is often the TLS ServerHello. There are also two deciders — argmax on every stale request, and the `Best` label | F1, the score itself | medium; needs a full ablation |
| 4 Self-organisation | How cheaply the system can be changed and tested. Dead code, six selectors and seven Best writers make every experiment expensive. They also let tests validate code that never runs (F5) | §2, D1, D2, F5 | low; no behaviour change |
| 5 Rules | Who may write what: one owner for Best; manual selection must not write learned state; performance evidence must not write access constraints; local failures are not node failures | D2, F2 | low–medium |
| 6 Information flows | Signals reach the wrong place or never arrive: UDP setup time enters TCP state; a reachability probe clears a performance doubt; unserved proxies get no new information; speed arrives only at close (in the October runs, 116 of 520 decisions came before any feedback) | F2, F3, F4 | low |
| 7 Reinforcing loops | "Success to the successful": only the served proxy learns, so the leader stays the leader. Exclusion escalation: an excluded proxy gets no samples, so it stays excluded | F2, F4 | medium |
| 8 Balancing-loop strength | Recovery after a transient slowdown took about 3 h in production. Doubt was meant to speed this up, but its promotion path is dead | F4, F5 | medium |
| 9 Delays | Feedback arrives at close, slower than decisions are made. The 1 s freshness window can expire after 50 ms because timestamps are whole seconds. EMA memory is counted in samples, not time | F1 | low |
| 10 Structure | The domain tree (redesigned in `rmASN`) | — | leave as is |
| 12 Parameters | About 60 constants (35 ms, 5%, 1.2×, cadence 25/5/2, …) | — | lowest leverage; tune last |

Two observations follow from the table:

- **F1 is mainly a delay problem (level 9), not a missing threshold.** Meadows' remedy when the
  delay can't be shortened is to slow the decision rate. Feedback here arrives at close and
  can't be sped up much. So the actuator should not switch faster than evidence arrives: keep
  the incumbent until a challenger's measured advantage exceeds a margin, and use a monotonic
  clock for freshness.
- **Phase 0 is not just tidying.** It works on level 4. Each later experiment is cheaper, and
  the "ablation tested dead code" failure (F5) can't recur.

### 5.2 Design rules

These rules replace the earlier module rewrite. Each one is applied inside existing files and call
sites (AGENTS.md: simplicity first).

- **R1 One objective.** Ranking, promotion and `Unwrap` use the same cost function, aimed at
  completion time: `first-read + size_hint / throughput` once throughput is measured. When
  throughput is unknown, it stays unknown: it may justify a limited trial, but never counts as a
  numeric advantage. (The October diagnosis showed a fixed 1000 ms penalty creating a false lead.)
- **R2 One writer per state variable.** `tcpBestProxy` changes in one function, called by
  promotion and failure. Manual selection does not write learned state. Delete `tcpProbed`.
- **R3 Upstream code is an interface, not a refactor target.** HostStatus, `exit.go`,
  `response.go` and `DomainAvoidance` are ported Alpha designs. Beta keeps them close to Alpha
  and changes only what *Beta* writes into them. Performance evidence stays out of them (fixes
  F2). Dead Beta-only code (`memory.go`, the legacy stats/weight layer) is removed. Alpha edits
  there resolve as "keep deleted". The LightGBM config surface stays, so configs still parse.
- **R4 Sensors write only to their own channel.** UDP gets its own setup-latency and failure
  fields, or writes only the UDP best. First-read time stays labelled as first-read, not HTTP TTFB.
- **R5 Preserve validated exploration structure.** Keep the candidate-cost bound, early business
  trials from the second connection, two cold trials, and no extra probes. Any replacement,
  including UCB or Thompson sampling, is a variant tested against this structure, not a rewrite of
  it. Amended in Phase 4: the cost bound compares URL-test delay with URL-test delay, and the
  coverage cadence (every 5th, or 2nd, connection while an eligible candidate is unmeasured) is
  gone. Mature routes re-explore only at the 25-connection rediscovery cadence. Both changes
  were measured, not assumed (see Phase 4).
- **R6 Aging is a loop-gain intervention, not a new subsystem.** If added, uncertainty about
  unserved proxies grows with time. It is implemented as a timestamp and variance on the
  existing cells, and evaluated by whether it shortens the 3-hour recovery without raising
  exploration cost.

### 5.3 Interfaces (systems-engineering view)

```
sensors (wrap*Conn, dialTCP, dialUDP)  ──observations──►  RouteTable (estimator + Best owner)
                                                              │ cost(proxy) per R1
Alpha-ported eligibility (HostStatus, exit, DomainAvoidance) ─┤ filters candidates only
                                                              ▼
                       planBusinessExploration + one rank function (policy)
                                                              ▼
                       raceStaggered (one actuator; serial = race with an unbounded stagger)
```

Each arrow is an existing call site. This reorganises responsibilities and adds no new layers.

## 6. Phases and verification

| Phase | Lever | Change | Requirement | Verification |
|---|---|---|---|---|
| 0 | 4 | Delete §2 dead Beta-only code and write-only state; merge D5 duplicates; drop the race guards from §4. Keep the Alpha-ported eligibility code and the LightGBM config surface | No change in decisions | `go test`, `-race`, vet clean. Replay one benchmark round with a fixed seed and compare decision traces (`[Smart] routed`, `[SmartScore]`) between old and new binaries: they should match apart from timing noise |
| 1 | 6, 5 | F3 separate UDP channel; F2 doubt stops writing HostStatus; manual selection stops writing Best; F5 decide (delete, or wire the download hold deliberately) | Each change alters only its target signal | One ablation per change, then a joint run (the October lesson: neutral alone does not mean neutral together). Audit that decisions actually changed |
| 2 | 3, 9 | R1 one cost function for rank, promotion and `Unwrap`; hysteresis applied at the actuator; monotonic freshness; R2 single Best writer | Completion-time ratio does not regress; fewer route flips | Full `advanced-web-loading-bench`: frozen binary, new seeds, 5 rounds. Report ratio, P50/P90/P99, per-site results, early vs late rounds, route usage and flip count |
| 3 | 7, 8 | R6 aging and uncertainty; optionally UCB/Thompson as variants | Faster recovery from transient slowdown, no added exploration cost | A degradation-and-recovery scenario (the `controller.doubt` stages) plus the full workload. Compare against Phase 2 |

### Status

- **Phase 0 (done).** Production code −4,916 / +116 lines. The scan helpers and the removed
  route-table setters that tests still use live in `_test.go` files. Two kept guards
  (`raceStaggered` nil conn, `onFail`) have deliberate tests and stay.
- **Phase 1 (done).**
  - F3: a UDP `PacketConn` writes only the UDP Best; TCP latency and `FailedCount` are untouched.
  - Manual selection still records latency and use count but no longer writes Best.
  - F2: instead of leaving HostStatus, doubt uses a new Beta-local code 9 (`HostStatusDoubt`).
    That reuses the existing per-host exclusion filter (AGENTS.md: reuse existing mechanisms)
    while fixing the actual defect. The exclusion is a fixed 5 min with no escalation. It does
    not move the code-2 backoff clock, does not count toward stop-loss, and is not lifted by a
    reachability answer or the `/robots.txt` probe. Codes 7, 8 and 9 share one predicate
    (`localExclusion`).
  - F5: deleted, not wired. This removed the doubt-specific promotion, the download hold and
    the now write-only `Doubt.RecentTTFB/RecentSpeed` and `qualityDoubt.recent`. Promotion
    stays with `PromoteConnectionScore`.
  - Each change has a regression test that fails on the pre-change code.
- **Phase 2 (done, scoped).**
  - F1: `routeOrder` is the one ordering for the TCP actuator and `Unwrap`. The incumbent leads
    unless the top-ranked challenger clears the same 5% margin that `PromoteConnectionScore`
    uses, computed by the shared `comparableScores`. An unmeasured speed or loss dimension is
    never an advantage. When a challenger leads, the incumbent stays in the race as fallback and
    keeps the Best label until the served connection confirms the gain at close.
  - That made the 1 s TCP freshness gate unnecessary, so the whole-second timestamp problem
    (level 9) went with it. Removed: `GetBestProxyIfFresh`, `tcpEvaluatedAt` (including its
    persisted field), `SetTCPProbedPreserveEvaluation`, the `raceAndWrap*` wrappers and
    `refreshAfterSample`. UDP keeps its own 1 s freshness (`smartUDPBestFreshness`).
  - R2: `setBestLocked` is the single writer of the TCP best. It bumps the generation and clears
    the doubt lease on every change. Before, the clears in `MarkFailed` and `RemoveProxy` left
    the lease in place.
  - Not done in this phase, to keep one behaviour change per ablation: `RankByScore` still gives
    a speed bonus to candidates that have a speed sample (an R1 asymmetry among non-incumbents),
    and `calculateScore` is still the objective rather than a completion-time estimate.
    `tcpProbed` stays because the REST snapshot exposes it.
- **Phase 3 (done, minimal R6).** Aging is one timestamp per cell plus two uses of it. No new
  scheduler or exploration budget was added.
  - `proxyCell.TTFBAt` records the last TTFB sample, persisted as `ttfb_at`. Data restored
    without it counts as old.
  - Estimator gain: `1 − (1−α)·e^(−age/10 min)`. A current estimate keeps α = 0.2 (1/3 for
    exploration), so behaviour on active routes is unchanged. A one-hour-old estimate keeps
    about 0.2% of its weight. This is the Kalman-gain view: prior variance grows with age.
  - Jitter weight falls with the same factor, because deviation from a stale baseline is drift,
    not jitter. Otherwise the first fresh sample after a transient would book the whole
    recovery as jitter and keep the node's score low.
  - The mature roll's existing review slot now picks the measured node with the oldest
    evidence, once that evidence is at least 10 min old. Before, it took the score runner-up,
    so a node slowed by a past transient was almost never re-measured. This is the 3-hour
    recovery in the production case. Cadence (25/5/2), cost and risk gates were unchanged by
    this phase (R5); Phase 4 later changed the cost gate and dropped the 5/2 cadence.
  - Not done: aging speed and loss, and UCB/Thompson variants.
  - Validation: see "Phase 3 aging: degradation-and-recovery test" below.
- **Phase 4 (done, measured on the quick scenario only).** Two coupled exploration changes.
  - `16218b66`: `explorationCostAllowed` treated a candidate's URL-test delay as a lower bound on
    its target TTFB. URL-test is a full HTTPS request to another host (300–1,700 ms) while a good
    first read is about 270 ms, so once the incumbent had a decent TTFB 94% of candidate checks
    were rejected and most targets stayed on the cold-race winner. The gate now compares URL-test
    delays with each other and allows a trial when the difference fits the existing damage budget
    `max(250 ms, 0.35 × incumbent TTFB)`, shared with `explorationWorthRisk`. Candidates passing
    rose from 6–12% to 49–55%; the top node's byte share fell from 59–82% to 36–40%.
  - `83224bfb`: with the wider gate nearly every route always had an unmeasured eligible
    candidate, so the coverage cadence turned about one connection in five into a trial, each
    spending a whole HTTP/2 connection (about 5.5 requests) on an unmeasured node. Mature routes
    now use only the 25-connection rediscovery cadence. `RouteTTFBProxyCount` and
    `ExpectedRouteFutureRequests` went with it. Roll trials fell from 92 to 0 over three rounds,
    cold trials unchanged.
  - The second change exists because of the first, so they must be judged together against
    Beta (the October lesson). The full `advanced-web-loading-bench` comparison of Beta
    `51a3d06a` and `83224bfb` has not been run yet.

### Benchmark results (advanced-web-loading-bench, prefer_asn off, 8,640 requests per job)

Page-load totals, ratio > 1 means the second version is faster. "Fixed" is the same ratio for the
two cores' fixed-route references and shows host noise.

| Comparison | Valid paired rounds | Ratio (mean of totals) | Fixed | Per-round range |
|---|---|---|---|---|
| Beta / Phase 0 | 3 | 1.065, 1.012, 1.003 | 0.999–1.005 | first round did not repeat |
| Beta / Phase 1 | 1 | 1.011 | 0.995 | — |
| Beta / Phase 2 | 1 | 1.021 | 1.002 | — |
| Beta / Phase 3 | 4 (round 4 Beta rerun alone) | 0.999 | 1.000–1.009 | 0.962–1.052 |
| Phase 2 / Phase 3 | 4 | 1.002 | 1.004 | 0.947–1.049 |

`advanced-web-loading-quick` (2,160 requests per job, 2× bandwidth caps; compare only with
itself):

| Comparison | Rounds | Ratio (overall) | Fixed | Per-round |
|---|---|---|---|---|
| Phase 3 / `16218b66` cost gate | 4 | 1.021 | ≤ 0.2% | 1.008–1.047, faster every round |
| `16218b66` / `83224bfb` cadence | 4 | 1.008 | ≤ 0.7% | 0.987, 1.019, 1.014, 1.014 |

Conclusion: no measurable speed change from any phase; a single round varies by up to ±5% (Beta
alone spans 6,425–6,979 s on the same scenario). The refactor's gains are structural and in
control-loop correctness, not throughput. Rounds lost to host port exhaustion (test suites run in
parallel) and a Docker port collision were excluded and are kept in the result directories.

Observed in every version, including Beta: 63–75% of bytes go through one node (the fixed-route
reference: 38%), and doubts cluster on that node across many targets within minutes. Each doubt
excludes the node per target for 5 min, which fits a target-local slowdown but not node-wide load.
This, not Phases 0–3, is the likeliest source of a real gain: treat clustered doubts as one
node-level cause, then give the objective a notion of shared node capacity.

Order rationale: cost rises and evidence weakens down the table. Phases 0 and 1 are cheap and
local, and each can ship independently. Phase 2 is the highest-leverage behaviour change
(the goal), and it depends on Phase 0 having reduced the selectors to one. Phase 3 changes the
learning dynamics and is the most speculative; your knowledge base has no recorded UCB/Thompson
results yet.

## 7. Knowledge used

- Knowledge-base entries: twelve leverage points; choosing a systems-science method;
  feedback-loop analysis; Gall's law; Smart simulation and exploration lessons (ablations,
  unknown-throughput bias, feedback timing, domain-tree prior limits); Smart production fault
  attribution (UDP shared latency, probe escalation, 3-hour recovery, 50 ms freshness expiry);
  your Smart engineering preferences (simplicity, completion-time goal, locate the layer before
  tuning, separate exploration risk, benefit and blame).
- Repository rules: `AGENTS.md` (simplicity, Alpha sync, no LightGBM, benchmark requirements).

## 8. R1 design: a completion-time objective without classifying connections

### The difficulty

Connections serve different purposes: one API call, an HTTP/2 connection carrying a whole page,
an idle WebSocket, a paced video stream, a bulk download. Their lifetimes differ by orders of
magnitude, and most of a long connection's lifetime is idle time that the user or the
application decides, not the proxy. Rating a proxy by connection completion time would mostly
measure that idle time. Classifying connections by purpose (port, SNI, ALPN, duration) to correct
for it is fragile and would be a new subsystem.

### The idea: score the exchange, not the connection

A connection is a sequence of bursts separated by idle gaps. The proxy affects how long each
burst takes, not how long the connection stays open. For one burst on route `r` through proxy `p`:

```
cost(p, r) = L(p, r) + S(r) / G(p, r)        (milliseconds)
```

- `L` is the response latency: the existing first-read TTFB estimate.
- `G` is the active goodput: bytes per second while data is actually flowing. Beta already
  measures this. `activeRate` in `tunnel/statistic/tracker.go` (Beta-only code) divides the
  bytes in 100 ms buckets that carry more than 1 KiB by the number of such buckets, so idle time
  is already excluded. That is what `MaxDownloadRate`, and therefore `cell.Speed`, means on Beta.
- `S` is the typical burst size of the route. It belongs to the site, not to the proxy, so it is
  learned from every proxy that serves the route. This is the only new measurement: `activeRate`
  counts a new burst whenever bytes arrive after at least one empty bucket (≥ 100 ms idle). At
  close, `S_c = DownloadTotal / bursts`. The route keeps an EMA of `log(S_c)` (a geometric mean,
  because burst sizes are heavy-tailed and one large download should not redefine the site).

Why this handles mixed connection purposes without knowing them:

| Traffic | `S(r)` | What decides the cost |
|---|---|---|
| API calls, small page resources | small | `L`; throughput barely matters |
| Bulk download, image or video segments | large | `G` |
| HTTP/2 page with concurrent streams | the merged burst | both, weighted by the real burst size |
| Idle WebSocket or keep-alive | idle excluded from bursts and from `G` | lifetime never enters |
| Paced stream (application-limited) | large, but `G` ≈ the pacing rate on every proxy | the `S/G` term is about equal across proxies and does not discriminate |

The cost is in the goal's unit, so the existing 5% switching margin becomes "5% of expected
time", and the estimate can be checked directly against OPT (Goodhart: a proxy metric is safe
only while it can still be compared with the goal).

### Rules carried over

- R1 stays: when `G` is unknown for either proxy, compare on `L` only. An unmeasured throughput
  never counts as an advantage. `G` keeps the existing `smartDownloadSampleBytes` (32 KiB)
  threshold.
- Upload-dominated routes: use the same formula with upload bytes once a route's upload total
  exceeds its download total. Not needed for the first version.
- Known bias: `L` is measured on the first burst and includes the proxy handshake, so for long
  connections it over-weights latency a little. Accept it first; measure before correcting.

### Cost of the change

One counter in `activeRate`, one field in the tracker info, one EMA per domain cell (not per
proxy), and `calculateScore` replaced by `cost` in ranking, promotion and `Unwrap`. No new
scheduler, no classification.

### Verification order

1. Offline, before writing code: from an existing full-bench run, compute `cost` per
   (target, proxy) from the logged TTFB, speed and per-connection bytes, and compare its rank
   correlation with the fixed-route OPT table against `calculateScore`'s. If it does not rank
   better offline, stop.
2. Add only the burst counter and log `S_c`; confirm the per-route values are stable across
   proxies (it should be a site property).
3. Switch the objective; full `advanced-web-loading-bench` against the current branch, 5 rounds.
