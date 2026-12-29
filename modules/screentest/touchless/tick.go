// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Operator-set and recorded state for one tick, carried through every
// primitive so an operator change mid-tick lands next tick whole
package touchless

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// TickContext is what begin_tick returns and every later primitive takes.
// Besides the assembled capabilities every effect runs through, it holds
// data, not decisions: planners stay pure. Most reads it backs are memoized
// once per tick, but not all — see the package doc
type TickContext struct {
	spec *pipelineSpec
	// scope is this run's pipeline identity, resolved from the workflow the
	// tick runs in, never from the spec or a script-supplied name
	scope pipeline.ResolvedScope
	// deps and exec are begin_tick's own assembly, from the spec's bindings
	// and this scope, so every primitive reaches them through the tick
	// handle it already carries
	deps Deps
	exec *executor
	// pipelineRunID is minted here so no later primitive can be handed an arbitrary one
	pipelineRunID int64
	// dryRun is begin_tick's own switch: every later primitive reads it from
	// here instead of taking its own dry_run parameter, so a tick is never
	// half dry
	dryRun     bool
	launchTags []string
	// thresholdOverridesByPhase holds every phase in scope with an active override this tick
	thresholdOverridesByPhase map[pipeline.PhaseType]map[string]thresholdOverride
	// participation nominates nodes for evidence to judge, including ones no
	// placement still holds, and carries the clock evidence can't; a node
	// this read misses self-heals via its next run
	participation map[string]runParticipant
	// routed are the participants our own record last sent to breakfix, with
	// the nodes routed away earlier this tick
	routed []string
	// noLaunchPartnerChange is the tick's one answer to the
	// touchless_no_launch_partner replay gate: false only on a tick recorded
	// before it, which raises no partner notice; deleted with the gate
	noLaunchPartnerChange bool
	// memo holds the tick's lazily filled reads and derived verdicts
	memo tickMemo
	log  tickLog
}

// tickMemo holds the tick's lazily filled reads and derived verdicts;
// everything here lives one tick
type tickMemo struct {
	// testStatuses memoizes test-status reads per (test, hostname): the first
	// read this tick is the tick's truth for that pair
	testStatuses map[string]*testStatusMemo
	// owedByHostname memoizes the evidence walk per hostname, valid for the
	// whole tick: its only inputs are the spec and testStatuses, and no
	// effect this tick invalidates either
	owedByHostname map[string]owedWork
	// occupantsByPhase memoizes the per-phase occupant census; keyed per
	// phase because reconcile and execute move nodes before the next
	// phase's select runs, so a phase's census must never leak into the next
	occupantsByPhase map[pipeline.PhaseType]*occupantCensus
	// classifications memoizes ClassifyNodes reads per (phase, hostname,
	// grouping unit): valid within a phase only, because reconcile and
	// execute change live state before the next phase's select reads
	classifications map[classifyKey]NodeClassification
	// placementByPhase memoizes the per-phase placement read (every spec
	// role's population and the unplaced nodes, in one call): keyed per phase, like
	// occupantsByPhase, because moves happen between phases and the next
	// phase must read fresh
	placementByPhase map[pipeline.PhaseType]placementRead
	// standing is the scope's raised conditions at tick start — the durable
	// dedup's view — read once so the orphaned-condition sweep judges the
	// same snapshot at every phase
	standing []NotificationCondition
	// launchedThisTick collects every hostname any phase dispatched this tick
	launchedThisTick map[string]bool
	// remediation memoizes the breakfix-attestation read per hostname: the
	// on_return fold's remediation input, read once per hostname per tick
	// like everything else here
	remediation readMemo[string, remediationEvents]
	// retestMarks memoizes each node's retest marks per (phase, node); zero
	// times mean none
	retestMarks readMemo[retestMarkKey, retestMarks]
	// platformHolds memoizes the BCM-health and lock-holder reads per
	// (phase, hostname), like classifications: discovery and the stray scan
	// otherwise ask the platform for the same hostname twice within one phase
	platformHolds readMemo[bcmLockKey, platformHold]
	// nodeIDs memoizes the registry's answer per hostname for the whole tick,
	// absence included as "": node identity does not move within a tick, and
	// every phase's cohort and census ask about overlapping hostnames
	nodeIDs readMemo[string, string]
	// repairNowByPhase is each phase's one clock read, so every repair window
	// a phase judges is judged at one instant
	repairNowByPhase map[pipeline.PhaseType]time.Time
	// membersByPhase holds each build of member facts; keyed per phase like
	// the census it reads, since moves land between phases
	membersByPhase map[membersKey]*phaseMembers
	// foldByPhase holds each phase's first fold: it reads only the memoized
	// reads above, the spec and participation, which is fixed once the tick
	// begins, so a later read of the same nodes folds the same answer
	foldByPhase map[pipeline.PhaseType]phaseFoldRead
}

// phaseFoldRead keeps the evidence read with its fold, so a later caller
// asking for the same nodes reuses both instead of reading and folding again
type phaseFoldRead struct {
	read      testRead
	snapshots []nodePhaseSnapshot
}

// snapshotsFor answers the fold for these nodes when it was made over the same
// identities in the same order; the fold never reads a node's labels, so only
// the snapshots' refs are restamped when the caller's differ
func (r phaseFoldRead) snapshotsFor(members []NodeRef) ([]nodePhaseSnapshot, bool) {
	if len(r.snapshots) != len(members) {
		return nil, false
	}
	relabeled := false
	for i, node := range members {
		folded := r.snapshots[i].NodeRef
		if folded.Hostname != node.Hostname || folded.DatacenterNodeID != node.DatacenterNodeID {
			return nil, false
		}
		relabeled = relabeled || folded != node
	}
	if !relabeled {
		return r.snapshots, true
	}
	out := slices.Clone(r.snapshots)
	for i := range out {
		out[i].NodeRef = members[i]
	}
	return out, true
}

// readMemo holds a keyed read's answers for the tick; presence says asked
type readMemo[K comparable, V any] map[K]V

// missing names the keys not asked yet, in the given order
func (m readMemo[K, V]) missing(keys []K) []K {
	out := make([]K, 0, len(keys))
	for _, key := range keys {
		if _, asked := m[key]; !asked {
			out = append(out, key)
		}
	}
	return out
}

// platformHold is one hostname's BCM and lock answers within one phase
type platformHold struct {
	cause  string
	down   bool
	holder lockHolder
	locked bool
}

// bcmLockKey is the BCM/lock memo's key: platform state is read fresh per
// phase, the same safety rule classifications follows
type bcmLockKey struct {
	phase    pipeline.PhaseType
	hostname string
}

// classifyKey is the classification memo's key: a hostname's group can
// differ per grouping unit, so the unit joins the hostname in the key
type classifyKey struct {
	phase    pipeline.PhaseType
	hostname string
	unit     groupingUnit
}

type retestMarkKey struct {
	phase            pipeline.PhaseType
	datacenterNodeID string
}

// noteLaunches records dispatched hostnames for the later gates of the same
// tick
func (t *TickContext) noteLaunches(hostnames []string) {
	if len(hostnames) == 0 {
		return
	}
	if t.memo.launchedThisTick == nil {
		t.memo.launchedThisTick = map[string]bool{}
	}
	for _, hostname := range hostnames {
		t.memo.launchedThisTick[hostname] = true
	}
}

// launchedAnywhere reports whether any phase dispatched the hostname this
// tick — the launch fact itself, so read ordering cannot decide whether a
// member's work reads as coming
func (t *TickContext) launchedAnywhere(hostname string) bool {
	return t.memo.launchedThisTick[hostname]
}

// repairNow reads the phase's clock once, so every repair window a phase
// judges is judged at one instant
func (t *TickContext) repairNow(ctx workflow.Context, phase pipeline.PhaseType) time.Time {
	now, read := t.memo.repairNowByPhase[phase]
	if !read {
		now = t.deps.Clock.Now(ctx)
		t.memo.repairNowByPhase[phase] = now
	}
	return now
}

// requireFitnessStore refuses a spec whose phase names a fitness policy when
// no store is configured to decide it. A spec naming none never reads the
// configuration, so ticks recorded before decisions existed replay unchanged
func requireFitnessStore(ctx workflow.Context, spec *pipelineSpec, fitness FitnessCapability) error {
	for _, phase := range spec.Phases {
		if phase.OnPassFitnessPolicy == nil {
			continue
		}
		configured, err := fitness.FitnessStoreConfigured(ctx)
		if err != nil {
			return fmt.Errorf("read the shared result store configuration: %w", err)
		}
		if !configured {
			return fmt.Errorf("phase %s names an on_pass fitness_policy, but no shared result store is configured to decide it; configure the screentest module's shared_result_store_publisher", phase.Name)
		}
		// one read answers every phase
		return nil
	}
	return nil
}

type testStatusMemo struct {
	asked    map[string]bool
	statuses map[string]nodeTestStatus
}

// beginTick takes the tick's one snapshot of runtime state up front, so every
// phase judges the same world and a wiring fault stops the tick before any effect
//
// Contract: one tick per workflow run — nothing memoized here outlives the
// run, so no snapshot leaks across continue-as-new
func (m *Module) beginTick(ctx workflow.Context, spec *pipelineSpec, scope pipeline.ResolvedScope, dryRun bool) (*TickContext, error) {
	if spec == nil {
		return nil, fmt.Errorf("begin_tick is missing its spec; refusing a producer bug")
	}
	deps, err := m.build(spec, scope)
	if err != nil {
		return nil, err
	}
	if err = deps.complete(); err != nil {
		return nil, err
	}
	// first of the tick's effects, so readers learn the pipeline even from a
	// tick that fails later. A dry tick records nothing, this included
	if !dryRun {
		if err = deps.ScreenTest.RegisterPipeline(ctx, pipeline.RegisterPipelineArgs{
			Scope:    scope.Scope(),
			ScriptID: scope.ScriptID(),
			Name:     spec.Name,
			Spec:     spec.encoded,
		}); err != nil {
			return nil, fmt.Errorf("begin_tick: %w", err)
		}
	}
	// before any node work: a test the spec names but no script registers
	// would otherwise surface only at launch, after discovery and gating
	for _, phase := range spec.Phases {
		if err = deps.ScreenTest.ResolveTest(ctx, phase.Name, phase.Suite); err != nil {
			return nil, fmt.Errorf("begin_tick: resolve tests: %w", err)
		}
	}
	// likewise for a spec asking for fitness decisions with no store to ask:
	// found only after a domain moved, every decision would be lost
	if err = requireFitnessStore(ctx, spec, deps.Fitness); err != nil {
		return nil, fmt.Errorf("begin_tick: %w", err)
	}
	var pipelineRunID int64
	if !dryRun {
		if pipelineRunID, err = deps.ScreenTest.GetOrCreatePipelineRun(ctx, scope); err != nil {
			return nil, err
		}
	}
	roles := slices.Sorted(maps.Keys(spec.roles))
	if err = deps.Placement.VerifyRoleContract(ctx, roles); err != nil {
		return nil, err
	}
	tick := &TickContext{
		spec:          spec,
		scope:         scope,
		deps:          deps,
		exec:          newExecutor(deps),
		pipelineRunID: pipelineRunID,
		dryRun:        dryRun,
		memo: tickMemo{
			testStatuses:     map[string]*testStatusMemo{},
			owedByHostname:   map[string]owedWork{},
			occupantsByPhase: map[pipeline.PhaseType]*occupantCensus{},
			classifications:  map[classifyKey]NodeClassification{},
			placementByPhase: map[pipeline.PhaseType]placementRead{},
			remediation:      readMemo[string, remediationEvents]{},
			retestMarks:      readMemo[retestMarkKey, retestMarks]{},
			platformHolds:    readMemo[bcmLockKey, platformHold]{},
			nodeIDs:          readMemo[string, string]{},
			repairNowByPhase: map[pipeline.PhaseType]time.Time{},
			membersByPhase:   map[membersKey]*phaseMembers{},
		},
	}
	if tick.launchTags, err = tick.deps.OperatorInputs.DynamicLaunchTags(ctx); err != nil {
		return nil, err
	}
	if tick.memo.standing, err = tick.deps.Notifier.Standing(ctx, tick.scope); err != nil {
		return nil, err
	}
	overridesByPhase, thresholdOverrideErr := tick.deps.OperatorInputs.ActiveThresholdOverrides(ctx, tick.scope)
	if thresholdOverrideErr != nil {
		return nil, thresholdOverrideErr
	}
	tick.thresholdOverridesByPhase = overridesByPhase
	tick.participation = map[string]runParticipant{}
	tick.noLaunchPartnerChange = changeVersion(ctx, noLaunchPartnerChangeID) != workflow.DefaultVersion
	for _, phase := range spec.Phases {
		participants, readErr := tick.deps.Evidence.RunParticipants(ctx, tick.scope, phase.Name, phase.Suite)
		if readErr != nil {
			return nil, readErr
		}
		for _, participant := range participants {
			// latest activity wins across phases: it anchors the wait clock
			known, ok := tick.participation[participant.Hostname]
			if !ok || participant.LastActiveAt.After(known.LastActiveAt) {
				tick.participation[participant.Hostname] = participant
			}
		}
	}
	// the routing record is the only thing that nominates a node breakfix
	// returned to no placement; the placement read still decides where it sits
	if len(tick.participation) > 0 {
		hostnames := slices.Sorted(maps.Keys(tick.participation))
		ids := make([]string, len(hostnames))
		for i, hostname := range hostnames {
			ids[i] = tick.participation[hostname].DatacenterNodeID
		}
		routed, err := tick.deps.Evidence.RoutedNodes(ctx, tick.scope, ids)
		if err != nil {
			return nil, err
		}
		for i, hostname := range hostnames {
			if routed[ids[i]] {
				tick.routed = append(tick.routed, hostname)
			}
		}
	}
	if err := m.stampRepairWindowStart(ctx, tick); err != nil {
		return nil, err
	}
	// no result carries a header failure, so the flush reports it
	if err := printTick(ctx, tick, headerLines(tick)); err != nil {
		tick.log.failed = append(tick.log.failed, fmt.Sprintf("print tick header: %v", err))
	}
	return tick, nil
}

// stampRepairWindowStart fetches the same remediation read the on_return
// fold uses and stamps each participant's repair-window anchor from it
//
//workflowcheck:ignore the map range only stamps each entry independently; no order is observable
func (m *Module) stampRepairWindowStart(ctx workflow.Context, tick *TickContext) error {
	if len(tick.participation) == 0 {
		return nil
	}
	hostnames := slices.Sorted(maps.Keys(tick.participation))
	remediation, err := m.remediationEventsFor(ctx, tick, hostnames)
	if err != nil {
		return err
	}
	for hostname, participant := range tick.participation {
		tick.participation[hostname] = withRepairWindow(participant, remediation[hostname])
	}
	return nil
}

// remediationEventsFor answers the breakfix-attestation read for hostnames
// already read this tick from the memo, reading only what is missing
//
//workflowcheck:ignore the map range only copies into a keyed map; no order is observable
func (m *Module) remediationEventsFor(ctx workflow.Context, tick *TickContext, hostnames []string) (map[string]remediationEvents, error) {
	if missing := tick.memo.remediation.missing(hostnames); len(missing) > 0 {
		events, err := tick.deps.Evidence.RemediationEvents(ctx, missing)
		if err != nil {
			return nil, err
		}
		for _, hostname := range missing {
			tick.memo.remediation[hostname] = events[hostname]
		}
	}
	// the memo is a superset of any one request; extra entries are inert
	return tick.memo.remediation, nil
}

// retestMarksFor answers the retest-marks read for node ids at a phase from
// the memo, reading only what is missing
func (m *Module) retestMarksFor(ctx workflow.Context, tick *TickContext, phase pipeline.PhaseType, ids []string) (map[string]retestMarks, error) {
	keys := make([]retestMarkKey, 0, len(ids))
	for _, id := range ids {
		keys = append(keys, retestMarkKey{phase: phase, datacenterNodeID: id})
	}
	if missing := tick.memo.retestMarks.missing(keys); len(missing) > 0 {
		asked := make([]string, 0, len(missing))
		for _, key := range missing {
			asked = append(asked, key.datacenterNodeID)
		}
		marks, err := tick.deps.Evidence.RetestMarks(ctx, tick.scope, phase, asked)
		if err != nil {
			return nil, err
		}
		for _, key := range missing {
			tick.memo.retestMarks[key] = marks[key.datacenterNodeID]
		}
	}
	out := make(map[string]retestMarks, len(ids))
	for _, id := range ids {
		out[id] = tick.memo.retestMarks[retestMarkKey{phase: phase, datacenterNodeID: id}]
	}
	return out, nil
}

// phaseEvidenceRaw answers the suite's statuses for nodes already read this
// tick from the memo, so every consumer sees the same snapshot
//
//workflowcheck:ignore the map range only copies into a keyed map; no order is observable
func (m *Module) phaseEvidenceRaw(ctx workflow.Context, tick *TickContext, phase pipeline.PhaseType, test suite, nodes []NodeRef) (testRead, error) {
	testName := test.name(phase)
	memo := tick.memo.testStatuses[testName]
	if memo == nil {
		memo = &testStatusMemo{asked: map[string]bool{}, statuses: map[string]nodeTestStatus{}}
		tick.memo.testStatuses[testName] = memo
	}
	missing := make([]NodeRef, 0, len(nodes))
	for _, node := range nodes {
		if node.DatacenterNodeID == "" {
			return testRead{}, fmt.Errorf("test %s evidence read got a node with no datacenter node id; refusing a producer bug", testName)
		}
		if !memo.asked[node.DatacenterNodeID] {
			missing = append(missing, node)
		}
	}
	if len(missing) > 0 {
		statuses, err := tick.deps.Evidence.ReadTestStatuses(ctx, tick.scope, phase, test, missing)
		if err != nil {
			return testRead{}, err
		}
		for _, node := range missing {
			memo.asked[node.DatacenterNodeID] = true
		}
		for id, status := range statuses {
			memo.statuses[id] = status
		}
	}
	// the memo is a superset of any one request; the fold looks nodes up
	// by identity, so extra entries are inert
	return testRead{Phase: phase, Test: test, Statuses: memo.statuses}, nil
}

func (m *Module) readPhaseSnapshots(ctx workflow.Context, tick *TickContext, phase phaseSpec, members []NodeRef) (testRead, []nodePhaseSnapshot, error) {
	if folded, known := tick.memo.foldByPhase[phase.Name]; known {
		if snapshots, same := folded.snapshotsFor(members); same {
			return folded.read, snapshots, nil
		}
	}
	read, err := m.phaseEvidenceRaw(ctx, tick, phase.Name, phase.Suite, members)
	if err != nil {
		return testRead{}, nil, err
	}
	remediation, err := m.remediationEventsFor(ctx, tick, hostnamesOf(members))
	if err != nil {
		return testRead{}, nil, err
	}
	route, err := failureRouteRole(tick.spec, phase)
	if err != nil {
		return testRead{}, nil, err
	}
	remediation = timelyReturns(members, remediation, tick.participation, route)
	read = dropReturnedCancels(read, members, remediation, route)
	// a phase that retests on return asks for every member's marks up front,
	// in one memoized read, so the fold runs once
	var marks map[string]retestMarks
	if route.retestsOnReturn() {
		if marks, err = m.retestMarksFor(ctx, tick, phase.Name, idsOf(members)); err != nil {
			return testRead{}, nil, err
		}
	}
	snapshots, err := planPhaseEvidence(phase, members, read, remediation, route, marks)
	if err != nil {
		return testRead{}, nil, err
	}
	if _, kept := tick.memo.foldByPhase[phase.Name]; !kept && len(members) > 0 {
		if tick.memo.foldByPhase == nil {
			tick.memo.foldByPhase = map[pipeline.PhaseType]phaseFoldRead{}
		}
		tick.memo.foldByPhase[phase.Name] = phaseFoldRead{read: read, snapshots: snapshots}
	}
	return read, snapshots, nil
}

// classifyMemo answers ClassifyNodes for hostnames already asked this phase
// under the given grouping unit from the memo, reading only the hostnames it
// has not yet asked
func (m *Module) classifyMemo(ctx workflow.Context, tick *TickContext, hostnames []string, phase pipeline.PhaseType, unit groupingUnit) (map[string]NodeClassification, error) {
	out := make(map[string]NodeClassification, len(hostnames))
	missing := make([]string, 0, len(hostnames))
	for _, hostname := range hostnames {
		key := classifyKey{phase: phase, hostname: hostname, unit: unit}
		if classification, asked := tick.memo.classifications[key]; asked {
			out[hostname] = classification
			continue
		}
		missing = append(missing, hostname)
	}
	if len(missing) > 0 {
		classifications, err := tick.deps.Classifier.ClassifyNodes(ctx, missing, unit)
		if err != nil {
			return nil, err
		}
		for _, classification := range classifications {
			tick.memo.classifications[classifyKey{phase: phase, hostname: classification.Hostname, unit: unit}] = classification
			out[classification.Hostname] = classification
		}
	}
	return out, nil
}

// lookupNodeIDs answers the registry lookup from the tick's memo, asking only
// hostnames not yet asked this tick
func lookupNodeIDs(ctx workflow.Context, tick *TickContext, hostnames []string) (map[string]string, error) {
	if missing := tick.memo.nodeIDs.missing(hostnames); len(missing) > 0 {
		found, err := tick.deps.Registry.LookupNodeIDs(ctx, missing)
		if err != nil {
			return nil, err
		}
		for _, hostname := range missing {
			tick.memo.nodeIDs[hostname] = found[hostname]
		}
	}
	out := make(map[string]string, len(hostnames))
	for _, hostname := range hostnames {
		if id := tick.memo.nodeIDs[hostname]; id != "" {
			out[hostname] = id
		}
	}
	return out, nil
}

// platformHoldsFor answers the platform's unavailable and lock-holder reads
// from the memo, reading only hostnames not yet asked this phase; with
// check_bcm off the BCM capability answers all-clear rather than being skipped
func platformHoldsFor(ctx workflow.Context, tick *TickContext, phase pipeline.PhaseType, hostnames []string) (map[string]string, map[string]lockHolder, error) {
	keys := make([]bcmLockKey, 0, len(hostnames))
	for _, hostname := range hostnames {
		keys = append(keys, bcmLockKey{phase: phase, hostname: hostname})
	}
	if missing := tick.memo.platformHolds.missing(keys); len(missing) > 0 {
		asked := make([]string, 0, len(missing))
		for _, key := range missing {
			asked = append(asked, key.hostname)
		}
		bcmUnavailable, err := tick.deps.BCM.UnavailableNodes(ctx, asked)
		if err != nil {
			return nil, nil, fmt.Errorf("read BCM health: %w", err)
		}
		lockHolders, err := tick.deps.Locks.ReadLockHolders(ctx, asked)
		if err != nil {
			return nil, nil, fmt.Errorf("read lock holders: %w", err)
		}
		for _, key := range missing {
			var hold platformHold
			hold.cause, hold.down = bcmUnavailable[key.hostname]
			hold.holder, hold.locked = lockHolders[key.hostname]
			tick.memo.platformHolds[key] = hold
		}
	}
	bcmOut, lockOut := map[string]string{}, map[string]lockHolder{}
	for _, key := range keys {
		if hold := tick.memo.platformHolds[key]; hold.down {
			bcmOut[key.hostname] = hold.cause
		}
		if hold := tick.memo.platformHolds[key]; hold.locked {
			lockOut[key.hostname] = hold.holder
		}
	}
	return bcmOut, lockOut, nil
}

// placementForPhase memoizes the phase's one placement read across every spec role
func (m *Module) placementForPhase(ctx workflow.Context, tick *TickContext, phase phaseSpec) (placementRead, error) {
	if read, memoized := tick.memo.placementByPhase[phase.Name]; memoized {
		return read, nil
	}
	roles := slices.Sorted(maps.Keys(tick.spec.roles))
	// the flag derives from executor results, so replay reproduces it
	freshness := placementRecent
	effected := tick.exec.takeEffected()
	if len(tick.memo.placementByPhase) == 0 || effected {
		freshness = placementFresh
	}
	read, err := tick.deps.Placement.NodesInRoles(ctx, roles, tick.routed, freshness)
	if err != nil {
		return placementRead{}, fmt.Errorf("read nodes in roles for phase %s: %w", phase.Name, err)
	}
	tick.memo.placementByPhase[phase.Name] = read
	return read, nil
}

// memoCounts sizes the tick's memo for the flush result — the audit-sized
// shape of what the tick judged, never the memos themselves
//
//workflowcheck:ignore the map ranges only sum lengths; no order is observable
func memoCounts(tick *TickContext) MemoCounts {
	if tick == nil {
		return MemoCounts{}
	}
	occupants := 0
	for _, census := range tick.memo.occupantsByPhase {
		occupants += len(census.roleByHostname)
	}
	return MemoCounts{
		Owed:       len(tick.memo.owedByHostname),
		Occupants:  occupants,
		Classified: len(tick.memo.classifications),
	}
}

func (t *TickContext) Attrs() scriptrt.StarDict {
	var out TickContext
	if t != nil {
		out = *t
	}
	name := ""
	if out.spec != nil {
		name = out.spec.Name
	}
	return scriptrt.StarDict{
		"pipeline":    scriptrt.MakeStarValue("the pipeline this tick's snapshot was taken for", name),
		"launch_tags": scriptrt.MakeStarValue("operator-set config stamps every launch this tick carries", out.launchTags),
	}
}

// thinRestatedRecords applies the delta rule to one action set, against a
// fresh stories read that bypasses the tick snapshot — the single-batch
// shape of thinRestatedBatches, for a call with nothing else to batch with
func (m *Module) thinRestatedRecords(ctx workflow.Context, tick *TickContext, actions []PlannedAction) ([]PlannedAction, error) {
	thinned, err := m.thinRestatedBatches(ctx, tick, [][]PlannedAction{actions})
	if err != nil {
		return nil, err
	}
	return thinned[0], nil
}

// thinRestatedBatches applies the delta rule against a fresh stories read,
// bypassing the tick snapshot so restatement judges against what earlier
// primitives and phases already wrote; every batch passed into one call
// shares that same read and hold fold
func (m *Module) thinRestatedBatches(ctx workflow.Context, tick *TickContext, batches [][]PlannedAction) ([][]PlannedAction, error) {
	seen := make(map[string]bool)
	var ids []string
	for _, actions := range batches {
		ids = recordedNodeIDs(actions, seen, ids)
	}
	// records never plan behavior: this is the delta rule's one read, never a
	// wider use that would let a story re-decide what evidence already settled
	stories := map[string]RecordedStory{}
	var err error
	if len(ids) > 0 {
		if stories, err = tick.deps.Evidence.RecordedStories(ctx, tick.scope, ids); err != nil {
			return nil, err
		}
	}
	seats := map[holdSeat]bool{}
	for _, actions := range batches {
		if seats, err = plannedHoldSeats(actions, seats); err != nil {
			return nil, err
		}
	}
	thinned := make([][]PlannedAction, len(batches))
	for i, actions := range batches {
		out, err := thinRecords(tick.spec, actions, stories, seats)
		if err != nil {
			return nil, err
		}
		thinned[i] = out
	}
	return thinned, nil
}
