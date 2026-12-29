// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The pipeline's per-node decisions over test evidence. Everything here is
// pure — facts in, verdict out; no cluster, no database, no clock — so a
// wrong rule shows up as a failing table row rather than as a node in the
// wrong placement
package touchless

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// Test event vocabulary. The recorded values alias the history package's
// constants so the two cannot drift; EventNone is this package's own
// derived value
const (
	EventPassed   = history.EventTypePassed
	EventFailed   = history.EventTypeFailed
	EventCanceled = history.EventTypeCanceled
	EventRunning  = history.EventTypeRunning
	EventUnknown  = history.EventTypeUnknown
	EventSkipped  = history.EventTypeSkipped

	// EventNone means the producer found no recorded history for this phase
	// within its read's horizon — none-as-far-back-as-we-looked, never a
	// guarantee the node never ran (a pass older than the horizon reads
	// exactly like no pass). Deliberately not the empty string: a zero-value
	// EventType is a producer bug and must fail closed, not read as "no
	// history"
	EventNone history.EventType = "NONE"
)

// blockingDefiniteness orders blocking classes, most definite first: at
// exhaustion the folded class becomes the routed record, and a real failure
// must not be understated by a vanished run beside it. Insert new classes at
// their position; ranks derive from the order
var blockingDefiniteness = []history.EventType{
	EventFailed, EventSkipped, EventUnknown, EventNone,
}

// nonBlockingEvents are handled by dedicated precedence rather than ranked.
// A new event class is added to exactly one of these two lists — the choice
// is itself the semantic decision — and everything else derives
var nonBlockingEvents = []history.EventType{EventRunning, EventCanceled, EventPassed}

var allKnownEvents = append(append([]history.EventType{}, nonBlockingEvents...), blockingDefiniteness...)

var knownEventSet = func() map[history.EventType]bool {
	set := make(map[history.EventType]bool, len(allKnownEvents))
	for _, event := range allKnownEvents {
		set[event] = true
	}
	return set
}()

var evidenceRank = func() map[history.EventType]int {
	rank := make(map[history.EventType]int, len(blockingDefiniteness))
	for i, class := range blockingDefiniteness {
		rank[class] = len(blockingDefiniteness) - i
	}
	return rank
}()

// blockingEvents is blockingDefiniteness as a set, for the switches that ask
// "is this a blocking class" without ranking it — derived, so a class added
// to the list is blocking everywhere at once
var blockingEvents = func() map[history.EventType]bool {
	set := make(map[history.EventType]bool, len(blockingDefiniteness))
	for _, event := range blockingDefiniteness {
		set[event] = true
	}
	return set
}()

// blockingTerminalEvents is blockingEvents minus EventNone: a settled verdict
// the disposition switch will route as exhausted, definite enough to carry a
// record. EventNone can settle exhausted too (evidence older than the read
// horizon), but terminal routing refuses it as a producer bug rather than
// record a failure with nothing behind it. Named once so routing and the
// settlement breakdown cannot list a different set than each other
var blockingTerminalEvents = func() map[history.EventType]bool {
	set := make(map[history.EventType]bool, len(blockingEvents))
	for event := range blockingEvents {
		if event != EventNone {
			set[event] = true
		}
	}
	return set
}()

// disposition is the execute primitive's per-node decision about test
// evidence in one phase — nothing else; discovery, exclusions, holds, and
// placement belong to other primitives' results. The retry policy in one
// sentence: evidence retries under the cap and routes at exhaustion; where
// it goes is the spec's on_fail table, and an absent entry leaves the node
// recorded in place
type disposition string

const (
	// dispositionFirstLaunch starts the node's first attempt. Separate from
	// Relaunch because a relaunch pulls passed peers back into the cohort
	dispositionFirstLaunch disposition = "FIRST_LAUNCH"
	// dispositionRelaunch retries a node with attempts remaining
	dispositionRelaunch disposition = "RELAUNCH"
	// dispositionWaitRunning leaves a node whose test is still in flight —
	// transient, unlike a gate hold (group-scoped) or a skip (permanent)
	dispositionWaitRunning disposition = "WAIT_RUNNING"
	// dispositionSettledPass is a settled pass, routing's to record and
	// graduate if the spec declares an edge. A separate class from Exhausted
	// so consumers never re-read the event: a passed member stays a cohort
	// peer for relaunches until its group moves
	dispositionSettledPass disposition = "SETTLED_PASS"
	// dispositionSettledExhausted is evidence at its cap: routing records it
	// where the spec's on_fail table says, or leaves it recorded in place
	dispositionSettledExhausted disposition = "SETTLED_EXHAUSTED"
	// dispositionSettledCredited is evidence a newer remediation-exit
	// attestation settled under on_return: credit — counts settled-passed
	// for owed-ness and graduation, but rewrites no record and mints no
	// pass. Engine-internal: a fold-level verdict, never a stored transition
	dispositionSettledCredited disposition = "SETTLED_CREDITED"
	// dispositionRetestPending is blocking evidence a newer exit postdates
	// under retest_phase: the unit's rerun supersedes it. A fold-level
	// verdict, never stored
	dispositionRetestPending disposition = "RETEST_PENDING"
	// dispositionRetestFailed is evidence at its cap again after the unit's
	// rerun that followed this node's return: another remediation trip would
	// repeat the cycle, so only an operator moves it on. A fold-level
	// verdict, never stored
	dispositionRetestFailed disposition = "RETEST_FAILED"
	// dispositionSkipCanceled leaves a canceled run alone: the engine cannot
	// tell an operator's cancel from a platform one, so it parks the node for
	// review rather than relaunch over a possible decision. No current
	// framework path records per-node CANCELED — today every cancellation,
	// graceful or hard, reads back as UNKNOWN with counted runs and travels
	// the blocking path (retried under the cap, routed at it). This class
	// exists so a framework that does record cancels gets the park, not a
	// blind relaunch over an intervention
	dispositionSkipCanceled disposition = "SKIP_CANCELED"
)

// allDispositions is the vocabulary's canonical list. Consumer tripwire
// tests range over it, so a new class cannot land without every consumer
// switch meeting it — the switches stay separate on purpose (each asks a
// different question), and this list is what keeps them from drifting apart
var allDispositions = []disposition{
	dispositionFirstLaunch, dispositionRelaunch, dispositionWaitRunning,
	dispositionSettledPass, dispositionSettledExhausted, dispositionSettledCredited,
	dispositionRetestPending, dispositionRetestFailed, dispositionSkipCanceled,
}

// Valid reports membership in the canonical vocabulary; classify layers
// refuse anything else up front, so no dispatch arm ever meets garbage
func (d disposition) Valid() bool {
	return slices.Contains(allDispositions, d)
}

// concluded reports evidence that will not change on its own: a verdict at
// its cap, a pass, or a credited return, as opposed to due, running, or
// parked work
func (d disposition) concluded() bool {
	return d == dispositionSettledPass || d.exhausted() || d == dispositionSettledCredited
}

// exhausted reports evidence at its cap, routed or parked after a failed retest
func (d disposition) exhausted() bool {
	return d == dispositionSettledExhausted || d == dispositionRetestFailed
}

// due reports evidence that owes a launch: a node's first attempt or a
// retry with attempts remaining
func (d disposition) due() bool {
	return d == dispositionFirstLaunch || d == dispositionRelaunch
}

// nodePhaseSnapshot is one node's evidence for one tick, read from recorded
// history so a fresh workflow reaches the same conclusions as a long-running
// one. Launchability is deliberately absent: routing reads history, gates
// read state, neither consults the other
type nodePhaseSnapshot struct {
	NodeRef
	LatestEvent  history.EventType
	NumberOfRuns int
	// RunsByEvent is the breakdown of the same blocking test NumberOfRuns came from
	RunsByEvent map[history.EventType]int
	// ReturnPolicy is the policy the node's return answers its blocking evidence
	// with, "" when none does: credit needs every required blocking test
	// postdated by a remediation-exit attestation, retest_phase any one
	ReturnPolicy returnPolicy
	// RetestResetAt and RetestReturnedAt are the reset after the node's return
	// and that return, zero when none follows it; at its cap the classifier
	// turns them into the failed-retest disposition
	RetestResetAt    time.Time
	RetestReturnedAt time.Time
	// Disposition is stamped once, where the evidence is folded, so consumers
	// can never disagree with the classifier or with each other
	Disposition disposition
}

// testEvidence is one node's recorded state for its phase's test.
// AdvisoryOnFailure mirrors the spec's can_advance_on_failure
type testEvidence struct {
	TestName          string
	LatestEvent       history.EventType
	NumberOfRuns      int
	RunsByEvent       map[history.EventType]int
	AdvisoryOnFailure bool
	// ReturnPolicy is the policy returnPolicyFor answers this test with: a newer
	// remediation-exit attestation postdates its latest blocking event
	ReturnPolicy returnPolicy
}

// foldPhaseEvidence collapses a node's evidence for its phase's test into
// the phase verdict. A credited blocking test settles as credit, and a
// required test's retest_phase stands for the phase
//
//workflowcheck:ignore the map range only validates counts; order can change which bad count an error names, never the verdict
func foldPhaseEvidence(test testEvidence) (history.EventType, int, map[history.EventType]int, returnPolicy, error) {
	if strings.TrimSpace(test.TestName) == "" {
		return "", 0, nil, "", fmt.Errorf("test evidence with empty test name; refusing a producer bug")
	}
	if test.NumberOfRuns < 0 {
		return "", 0, nil, "", fmt.Errorf("test %s has negative run count %d; refusing a producer bug", test.TestName, test.NumberOfRuns)
	}
	// as fail-closed as the disposition switch it fronts
	if !knownEventSet[test.LatestEvent] {
		return "", 0, nil, "", fmt.Errorf("test %s has unrecognized event %q; refusing to fold it", test.TestName, test.LatestEvent)
	}
	if test.LatestEvent == EventNone && test.NumberOfRuns > 0 {
		return "", 0, nil, "", fmt.Errorf("test %s has no recorded history yet %d counted runs; refusing a producer bug", test.TestName, test.NumberOfRuns)
	}
	if test.LatestEvent == EventNone && test.ReturnPolicy == returnCredit {
		// the credit verdict compares the attestation against a recorded
		// event; crediting nothing would mint evidence from thin air
		return "", 0, nil, "", fmt.Errorf("test %s has no recorded history yet a credit verdict; refusing a producer bug", test.TestName)
	}
	for eventType, count := range test.RunsByEvent {
		if count < 0 || count > test.NumberOfRuns {
			return "", 0, nil, "", fmt.Errorf("test %s counts %d %s runs of %d; refusing a producer bug", test.TestName, count, eventType, test.NumberOfRuns)
		}
	}
	retestPolicy := returnPolicy("")
	if !test.AdvisoryOnFailure && test.ReturnPolicy == returnRetestPhase {
		retestPolicy = returnRetestPhase
	}
	switch {
	case test.LatestEvent == EventRunning:
		// a node mid-test must not be moved, advisory or not
		return EventRunning, test.NumberOfRuns, nil, retestPolicy, nil
	case test.AdvisoryOnFailure && test.LatestEvent == EventNone:
		// an advisory-only phase advances on completion, not verdict; an
		// advisory test with no run within the evidence horizon keeps it open
		// so a vacuous pass cannot skip it.
		// runs stay 0: NONE with counted runs reads as a producer bug downstream
		return EventNone, 0, nil, retestPolicy, nil
	case test.AdvisoryOnFailure:
		// an advisory outcome never gates a node; all a phase owes an advisory test is one run
		return EventPassed, test.NumberOfRuns, nil, retestPolicy, nil
	case test.LatestEvent == EventCanceled:
		// a cancellation is an intervention: parking loses nothing, the
		// failure evidence keeps, and routing resumes once it is resolved
		return EventCanceled, test.NumberOfRuns, nil, retestPolicy, nil
	case test.LatestEvent == EventPassed:
		return EventPassed, test.NumberOfRuns, nil, retestPolicy, nil
	case !blockingEvents[test.LatestEvent]:
		// the non-blocking classes each have an arm above; a class landing
		// here by elimination would count as blocking without anyone
		// deciding it should
		return "", 0, nil, "", fmt.Errorf("test %s has non-blocking event %q with no fold arm; refusing a producer bug", test.TestName, test.LatestEvent)
	case test.LatestEvent == EventFailed && test.NumberOfRuns == 0:
		// a failure is a run's outcome, so it cannot stand on none
		return "", 0, nil, "", fmt.Errorf("test %s has blocking event %q with no counted runs; refusing a producer bug", test.TestName, test.LatestEvent)
	}
	// with no counted runs the breakdown is empty, whatever the read carried
	runsByEvent := map[history.EventType]int{}
	if test.NumberOfRuns > 0 {
		runsByEvent = test.RunsByEvent
	}
	if test.ReturnPolicy == returnCredit {
		return test.LatestEvent, test.NumberOfRuns, runsByEvent, returnCredit, nil
	}
	return test.LatestEvent, test.NumberOfRuns, runsByEvent, retestPolicy, nil
}

// decideDisposition picks what to do with one node. The switch is total over
// the known event vocabulary and fails closed: an unrecognized event class
// must never fall through to a launch
func decideDisposition(snapshot nodePhaseSnapshot, maxTestRuns int) (disposition, error) {
	if snapshot.DatacenterNodeID == "" {
		return "", fmt.Errorf("node %s has no datacenter node id; refusing a producer bug", snapshot.Hostname)
	}
	if snapshot.NumberOfRuns < 0 {
		return "", fmt.Errorf("node %s has negative run count %d; refusing a producer bug", snapshot.Hostname, snapshot.NumberOfRuns)
	}
	if maxTestRuns < 1 {
		return "", fmt.Errorf("max test runs must be at least 1, got %d", maxTestRuns)
	}
	if snapshot.LatestEvent == EventNone && snapshot.NumberOfRuns > 0 {
		return "", fmt.Errorf("node %s has no recorded history yet %d counted runs; refusing a producer bug", snapshot.Hostname, snapshot.NumberOfRuns)
	}
	// the dual guard: these verdicts each imply a history row, so a zero
	// count is evidence contradicting itself
	switch snapshot.LatestEvent {
	case EventPassed, EventFailed, EventCanceled:
		if snapshot.NumberOfRuns == 0 {
			return "", fmt.Errorf("node %s has verdict %s with no counted runs; refusing a producer bug", snapshot.Hostname, snapshot.LatestEvent)
		}
	}
	switch event := snapshot.LatestEvent; {
	case event == EventRunning:
		// never consults launchability: the node is occupied by our own test
		return dispositionWaitRunning, nil
	case event == EventCanceled:
		return dispositionSkipCanceled, nil
	case event == EventPassed:
		return dispositionSettledPass, nil
	case blockingEvents[event]:
		// class distinctions survive in what gets recorded, never here
		switch snapshot.ReturnPolicy {
		case "":
		case returnCredit:
			// the two-record read already proved a routing and a newer exit
			// attestation, so the blocking evidence is settled whatever the
			// cap says: attempts spent before the routing are that epoch's
			if snapshot.NumberOfRuns == 0 {
				return "", fmt.Errorf("node %s carries a credit verdict with no counted runs; refusing a producer bug", snapshot.Hostname)
			}
			return dispositionSettledCredited, nil
		case returnRetestPhase:
			return dispositionRetestPending, nil
		default:
			return "", fmt.Errorf("node %s carries unknown return policy %q; refusing a producer bug", snapshot.Hostname, snapshot.ReturnPolicy)
		}
		if snapshot.NumberOfRuns == 0 {
			return dispositionFirstLaunch, nil
		}
		if snapshot.NumberOfRuns >= maxTestRuns {
			// attempts exhausted: the evidence is settled as-is and routing
			// decides where it lands (the spec's on_fail table, or hold)
			if !snapshot.RetestResetAt.IsZero() {
				return dispositionRetestFailed, nil
			}
			return dispositionSettledExhausted, nil
		}
		return dispositionRelaunch, nil
	default:
		return "", fmt.Errorf("node %s has unrecognized test event %q; refusing to decide a disposition for it", snapshot.Hostname, snapshot.LatestEvent)
	}
}

// advancesWalk reports a settlement the evidence walk moves past: a pass, or
// a credit that settled the phase without one — named once so every walk
// over this evidence agrees on what counts as past
func advancesWalk(d disposition) bool {
	return d == dispositionSettledPass || d == dispositionSettledCredited
}

// owedFromChain derives one node's owed-work verdict from its folded
// passing chain
func owedFromChain(chain []phaseFold) owedWork {
	verdict := owedWork{}
	furthestPass := -1
	for i, fold := range chain {
		// a credited settlement advances the walk the way a pass does: the
		// two-record read already settled the phase, and re-owing it would
		// rerun the very test the credit policy settles
		if advancesWalk(fold.snapshot.Disposition) {
			furthestPass = i
		}
		if fold.snapshot.Disposition == dispositionWaitRunning {
			verdict.RunningAnywhere = true
		}
	}
	if furthestPass >= 0 && chain[furthestPass].phase.Terminal() {
		verdict.Graduated, verdict.Phase = true, *chain[furthestPass].phase
		verdict.Snapshot = *chain[furthestPass].snapshot
		return verdict
	}
	owed := chain[furthestPass+1]
	verdict.Phase = *owed.phase
	verdict.Snapshot = *owed.snapshot
	return verdict
}

// memberState is a group member's one state at one phase. Unknown values
// refuse as a producer bug, so a new state cannot land unhandled
type memberState string

const (
	// stateDue owes a launch at this phase
	stateDue memberState = "due"
	// stateSettled passed or was credited here and rides along
	stateSettled memberState = "settled"
	// stateComing returns on its own; the verdict names why. Repairing: in
	// repair inside its wait, located in an awaited failure destination, or
	// under an open breakfix entry while in a testing role
	stateComing memberState = "coming"
	// stateHeldByOthers sits under someone else's drain or job with none of
	// our work in flight
	stateHeldByOthers memberState = "held_by_others"
	// stateParked needs an operator: a canceled run, or an exhaustion no
	// failure route reaches
	stateParked memberState = "parked"
	// stateStranded owes a phase its wider-than-node group already moved past
	stateStranded memberState = "stranded"
	// stateMovedOn was carried past this phase by a later settlement
	stateMovedOn memberState = "moved_on"
	// stateIgnored is never counted and never owed; the verdict names why
	stateIgnored memberState = "ignored"
)

var allMemberStates = []memberState{
	stateDue, stateSettled, stateComing, stateHeldByOthers,
	stateParked, stateStranded, stateMovedOn, stateIgnored,
}

// ignoredReason says why an ignored member is not counted
type ignoredReason string

const (
	// ignoredExcluded: its platform state bars it from launching here
	ignoredExcluded ignoredReason = "excluded"
	// ignoredVanished: no watched role holds it and our routing record did not send it away
	ignoredVanished ignoredReason = "vanished"
	// ignoredOverdue: its repair outlived the wait, so the group proceeds without it
	ignoredOverdue ignoredReason = "overdue"
	// ignoredReturnedLate: it came back from repair after the wait ran out, and is never taken back
	ignoredReturnedLate ignoredReason = "returned_late"
	// ignoredWrittenOff: it sits in, or is routed to, a destination it never returns from
	ignoredWrittenOff ignoredReason = "written_off"
	// ignoredHandedOff: an operator moved it into the graduation target while its walk still owes a phase; the engine never pulls it back
	ignoredHandedOff ignoredReason = "handed_off"
)

// comingReason says why a coming member returns on its own, since readers
// treat our own work, a routed failure and a repair differently
type comingReason string

const (
	// comingRunning: our test runs at the phase it owes
	comingRunning comingReason = "running"
	// comingInFlight: our lock, a dispatch this tick, or our run elsewhere holds it
	comingInFlight comingReason = "in_flight"
	// comingRouted: its exhaustion leaves, or left, through the failure route
	comingRouted comingReason = "routed"
	// comingRetest: back from repair, its unit's rerun pending
	comingRetest comingReason = "retest"
	// comingRepairing: it is in remediation inside its wait
	comingRepairing comingReason = "repairing"
	// comingUpstream: it is due at an earlier phase
	comingUpstream comingReason = "upstream"
)

// parkedReason says why only an operator moves a parked member on, since
// each takes its own review wording
type parkedReason string

const (
	parkedCanceled parkedReason = "canceled"
	parkedUnrouted parkedReason = "unrouted"
	// parkedRetestFailed: it failed its retest, so another remediation trip would repeat the cycle
	parkedRetestFailed parkedReason = "retest_failed"
)

// parkedReasons is the vocabulary's canonical list, in the order a review names them
var parkedReasons = []parkedReason{parkedCanceled, parkedUnrouted, parkedRetestFailed}

// memberVerdict is one member's state at one phase. Owed is the phase its
// walk owes, or graduated from, so a fact keys at that phase and the phases
// it blocks stay silent
type memberVerdict struct {
	State   memberState
	Ignored ignoredReason
	Coming  comingReason
	Parked  parkedReason
	Owed    pipeline.PhaseType
	// RetestResetAt and RetestReturnedAt are the times a retest_failed park rests on: the
	// reset the failed rerun followed and the return before it
	RetestResetAt    time.Time
	RetestReturnedAt time.Time
	// Repairing and Wait carry the repair place the member was judged at:
	// whether it is away in one, and the wait it runs under or outlived
	Repairing bool
	Wait      time.Duration
	// SentTo is the role a written-off member was sent to
	SentTo string
}

func (v memberVerdict) owedHere(phase phaseSpec) bool {
	return v.Owed == phase.Name
}

// overdueHere is a member whose repair outlived its wait, owed at this phase:
// its group raises the notice
func (v memberVerdict) overdueHere(phase phaseSpec) bool {
	return v.State == stateIgnored && (v.Ignored == ignoredOverdue || v.Ignored == ignoredReturnedLate) && v.owedHere(phase)
}

// parkedHere is a park whose one review this phase raises
func (v memberVerdict) parkedHere(phase phaseSpec) bool {
	return v.State == stateParked && v.owedHere(phase)
}

// retestsHere says the member's own rerun is the reset planned at this phase: it
// is back from repair and owes this phase's unit rerun
func (v memberVerdict) retestsHere(phase phaseSpec) bool {
	return v.State == stateComing && v.Coming == comingRetest && v.owedHere(phase)
}

// leavingRoute is the failure route recorded with the member's outcome: only a
// member leaving through the route (sent there now or written off by it)
// carries it; every other member records none. A member under repair carries
// it held, exhausted or not
func (v memberVerdict) leavingRoute(route failureRoute) failureRoute {
	if v.State == stateComing && v.Coming == comingRepairing {
		route.held = true
		return route
	}
	if (v.State == stateComing && v.Coming == comingRouted) || (v.State == stateIgnored && v.Ignored == ignoredWrittenOff) {
		return route
	}
	return failureRoute{}
}

// supersededPass is the one moved-on member a phase still settles: its pass
// graduates from here
func (v memberVerdict) supersededPass(d disposition) bool {
	return v.State == stateMovedOn && d == dispositionSettledPass
}

// refuseState names the reader, so a missing arm points at its switch
func refuseState(hostname string, v memberVerdict, reader string) error {
	return fmt.Errorf("member %s with verdict %+v reached %s with no arm for it; refusing a producer bug", hostname, v, reader)
}

// memberFacts is one member's facts at one phase: inputs only, never a state
type memberFacts struct {
	Hostname string
	// Group is the label the member is grouped under, from its place at the phase's unit
	Group string
	Walk  owedWork
	// Evidence is the member's own fold at this phase, read once the walk
	// reaches this phase
	Evidence disposition
	// Discovered places the member in this phase's own role; Located is the
	// role holding it, nil when none does
	Discovered bool
	Located    *role
	// Unplaced says the member sits in no placement and our routing record sent it away
	Unplaced bool
	// Live is the member's platform state after the BCM and lock overlay;
	// nil when no live read reaches the question. Lock names the screen test
	// holding it when the read found one
	Live *NodeClassification
	Lock *lockHolder
	// Launched says a phase dispatched the member this tick
	Launched bool
	// Participated says a run row names the member; RepairWindowStart is that
	// row's repair clock, ReturnedAt its remediation exit, and OpenRemediationEntry says
	// an open entry newer than the node's last run, if it ran
	Participated         bool
	RepairWindowStart    time.Time
	ReturnedAt           time.Time
	OpenRemediationEntry bool
	// PeerPassedOn says a peer of the member's wider-than-node group was
	// passed on past the phase the member owes without it
	PeerPassedOn bool
}

// ourWorkInFlight says a run, a dispatch this tick, or our lock holds the
// member somewhere
func (f *memberFacts) ourWorkInFlight() bool {
	return (f.Live != nil && f.Live.LockCustody) || f.Walk.RunningAnywhere || f.Launched
}

// vanished says no place is left to judge or label the member by
func (f *memberFacts) vanished() bool {
	return !f.Discovered && f.Located == nil && !f.Unplaced
}

// passedOn says the member's group let it go past the phase: it passed
// there and left the phase's role or began the work after it, so a peer
// still owing the phase no longer shares its run
func (f *memberFacts) passedOn(spec *pipelineSpec, phase phaseSpec) bool {
	left := f.Located == nil || f.Located.name != phase.Role
	return f.Walk.pastPhase(spec, phase.Name) && (left || f.beganAfter(phase))
}

// beganAfter says the member is at work past the phase it passed; a terminal
// phase's own graduation is still that phase's work
func (f *memberFacts) beganAfter(phase phaseSpec) bool {
	if f.Walk.Graduated {
		return !phase.Terminal()
	}
	return f.Walk.Phase.Name != phase.OnPassTo || f.Walk.RunningAnywhere || f.Walk.Snapshot.Disposition != dispositionFirstLaunch
}

// classifyMember is the one answer to what a member is at this phase. Pure
// and fail-closed: an unmapped launchability, role class or disposition
// refuses a producer bug rather than default into a state
func classifyMember(spec *pipelineSpec, phase phaseSpec, f memberFacts, now time.Time) (memberVerdict, error) {
	if !f.Walk.Graduated && f.Walk.Phase.Name == "" {
		return memberVerdict{}, fmt.Errorf("member %s carries no evidence walk; refusing a producer bug", f.Hostname)
	}
	w, err := workFor(spec, phase, &f)
	if err != nil {
		return memberVerdict{}, err
	}
	return judgeWork(f, w, now)
}

// workFor picks the work a member is judged by: this phase's own evidence
// once a discovered member's walk reaches it, else the work its walk owes
func workFor(spec *pipelineSpec, phase phaseSpec, f *memberFacts) (workAt, error) {
	// a member its group passed on never rejoins the phase, present or not
	passedBeyond := f.passedOn(spec, phase)
	if !f.Discovered && passedBeyond {
		return workAt{phase: f.Walk.Phase.Name, superseded: true}, nil
	}
	owed := f.Walk.Phase
	inRole := f.Located != nil && f.Located.name == owed.Role
	if f.Discovered {
		prerequisite, err := spec.prerequisiteOf(phase)
		if err != nil {
			return workAt{}, err
		}
		if f.Live == nil {
			return workAt{}, fmt.Errorf("discovered member %s carries no live state; refusing a producer bug", f.Hostname)
		}
		if prerequisite == nil || f.Walk.pastPhase(spec, prerequisite.Name) {
			route, err := failureRouteRole(spec, phase)
			return workAt{phase: f.Walk.Phase.Name, here: true, evidence: f.Evidence, superseded: passedBeyond, route: route, inRole: true}, err
		}
		inRole = owed.Role == phase.Role
	}
	// a pass or credit advances the walk, so it is never the owed work
	if advancesWalk(f.Walk.Snapshot.Disposition) {
		return workAt{}, fmt.Errorf("member %s owes %s with disposition %q; refusing a producer bug", f.Hostname, owed.Name, f.Walk.Snapshot.Disposition)
	}
	route, err := failureRouteRole(spec, owed)
	return workAt{phase: owed.Name, here: owed.Name == phase.Name, evidence: f.Walk.Snapshot.Disposition, route: route, inRole: inRole}, err
}

// workAt is one phase's work for a member and whether routing can act on it
type workAt struct {
	phase      pipeline.PhaseType
	here       bool
	evidence   disposition
	superseded bool
	route      failureRoute
	inRole     bool
}

func (w workAt) exhaustedOnRoute() bool {
	return w.evidence == dispositionSettledExhausted && w.route.routed
}

// routed says the exhaustion leaves through the failure route, which acts
// only where the member stands in the owed phase's role
func (w workAt) routed() bool {
	return w.exhaustedOnRoute() && w.inRole
}

// parks names why only an operator moves the work on, empty when it is not
func (w workAt) parks() parkedReason {
	switch {
	case w.evidence == dispositionSkipCanceled:
		return parkedCanceled
	case w.evidence == dispositionRetestFailed:
		return parkedRetestFailed
	case w.evidence == dispositionSettledExhausted && !w.routed():
		return parkedUnrouted
	}
	return ""
}

// judgeWork is the one precedence every member passes through and the one
// place a state is assigned, rung by rung down the member ladder. Routing
// acts only in the owed phase's own role, so an exhaustion anywhere else
// waits on an operator
func judgeWork(f memberFacts, w workAt, now time.Time) (memberVerdict, error) {
	if f.vanished() {
		return memberVerdict{State: stateIgnored, Ignored: ignoredVanished, Owed: w.phase}, nil
	}
	if w.superseded {
		return memberVerdict{State: stateMovedOn, Owed: w.phase}, nil
	}
	if !w.evidence.Valid() {
		return memberVerdict{}, fmt.Errorf("member %s carries disposition %q outside the vocabulary; refusing a producer bug", f.Hostname, w.evidence)
	}
	place, err := placeOf(f, w, now)
	if err != nil {
		return memberVerdict{}, err
	}
	if place.ignored != "" {
		return memberVerdict{State: stateIgnored, Ignored: place.ignored, Owed: w.phase, Wait: place.wait, SentTo: place.sentTo}, nil
	}
	reason := comingFor(&f, w, place.repair)
	switch {
	case place.repair:
		return memberVerdict{State: stateComing, Coming: reason, Owed: w.phase, Repairing: true, Wait: place.wait}, nil
	case advancesWalk(w.evidence):
		// a settlement here owes this phase nothing, whatever runs elsewhere
		return memberVerdict{State: stateSettled, Owed: w.phase}, nil
	case reason != "":
		return memberVerdict{State: stateComing, Coming: reason, Owed: w.phase}, nil
	case w.parks() != "":
		// judged before any live read: a hold beside a settled failure would
		// alternate with the failure row tick over tick
		parked := memberVerdict{State: stateParked, Parked: w.parks(), Owed: w.phase}
		if parked.Parked == parkedRetestFailed {
			parked.RetestResetAt, parked.RetestReturnedAt = f.Walk.Snapshot.RetestResetAt, f.Walk.Snapshot.RetestReturnedAt
		}
		return parked, nil
	}
	if live, reached, err := liveVerdict(&f, w); reached || err != nil {
		return live, err
	}
	return dueVerdict(&f, w)
}

// location is what a member's whereabouts alone decide: a place it never
// comes back from (ignored, with the role it was sent to), or a repair whose
// wait applies; the zero value rules nothing out
type location struct {
	ignored ignoredReason
	repair  bool
	wait    time.Duration
	sentTo  string
}

// routeTook says the member's failure route is what took it from its work: it
// stands in the owed role with its attempts spent, or sits outside every pipeline role with a
// run on record and attempts spent
func (f *memberFacts) routeTook(w workAt) bool {
	return w.routed() || (f.Located == nil && f.Participated && w.exhaustedOnRoute())
}

// locate classifies where the member sits
func locate(f *memberFacts, w workAt) (location, error) {
	if f.routeTook(w) && w.route.destination.class == roleClassUnhealthyFailure {
		// it never returns from there, so no later exit reopens it
		return location{ignored: ignoredWrittenOff, sentTo: w.route.toRole}, nil
	}
	if f.Located == nil {
		// the fold already credits an in-time return, so evidence still
		// exhausted means the member is away, or came back too late to count
		away := f.routeTook(w) && !returnedLate(f.RepairWindowStart, f.ReturnedAt, w.route)
		if !away {
			return openEntryRepair(f, w), nil
		}
		switch w.route.destination.class {
		case roleClassAwaitedFailure:
			return location{repair: true, wait: w.route.destination.wait}, nil
		default:
			return location{}, fmt.Errorf("member %s is away in repair routed to a %q destination; refusing a producer bug", f.Hostname, w.route.destination.class)
		}
	}
	switch f.Located.class {
	case roleClassTesting:
		return openEntryRepair(f, w), nil
	case roleClassAwaitedFailure:
		return location{repair: true, wait: f.Located.wait}, nil
	case roleClassUnhealthyFailure:
		return location{ignored: ignoredWrittenOff, sentTo: f.Located.name}, nil
	case roleClassGraduationTarget:
		// an operator moved it out while its walk still owes
		return location{ignored: ignoredHandedOff}, nil
	case "":
		return location{}, fmt.Errorf("located member %s carries no role record; refusing a producer bug", f.Hostname)
	default:
		return location{}, fmt.Errorf("member %s located in role %s of unmapped class %q; refusing a producer bug", f.Hostname, f.Located.name, f.Located.class)
	}
}

// an open breakfix entry puts a member in repair even while it sits in a
// testing role, where breakfix repairs in place; the phase's failure route sets the wait
func openEntryRepair(f *memberFacts, w workAt) location {
	if !f.OpenRemediationEntry || !w.route.awaitsReturn() {
		return location{}
	}
	return location{repair: true, wait: w.route.destination.wait}
}

// placeOf turns where the member sits into what that alone decides
func placeOf(f memberFacts, w workAt, now time.Time) (location, error) {
	at, err := locate(&f, w)
	if err != nil {
		return location{}, err
	}
	if at.ignored != "" {
		return at, nil
	}
	if at.repair {
		return repairPlace(&f, at.wait, now)
	}
	if returnedLate(f.RepairWindowStart, f.ReturnedAt, w.route) {
		return location{ignored: ignoredReturnedLate, wait: w.route.destination.wait}, nil
	}
	return location{}, nil
}

// where says where the member sits, for a reason's prose: a locative phrase
func (f *memberFacts) where() string {
	if f.Located == nil {
		return "outside every pipeline role"
	}
	return "in role " + f.Located.name
}

// repairPlace judges a member in repair against its wait
func repairPlace(f *memberFacts, wait time.Duration, now time.Time) (location, error) {
	if wait <= 0 {
		return location{}, fmt.Errorf("repair member %s carries no wait window; refusing a producer bug", f.Hostname)
	}
	// a zero anchor would date the repair to the epoch and read overdue on arrival
	if f.RepairWindowStart.IsZero() {
		return location{}, fmt.Errorf("repair member %s carries no repair anchor; refusing a producer bug", f.Hostname)
	}
	if overdue(f.RepairWindowStart, wait, now) {
		return location{ignored: ignoredOverdue, wait: wait}, nil
	}
	return location{repair: true, wait: wait}, nil
}

// overdue is the one lateness test: a repair window whose wait ran out
// before at, judged at now under repair and at the exit once back
func overdue(start time.Time, wait time.Duration, at time.Time) bool {
	return at.Sub(start) > wait
}

// returnedLate says an exit came after the route's wait ran out: a late return
// is no return, so the member is never taken back
func returnedLate(start, returnedAt time.Time, route failureRoute) bool {
	return route.awaitsReturn() && !returnedAt.IsZero() && overdue(start, route.destination.wait, returnedAt)
}

// comingFor names why the member returns on its own, empty when it does not
func comingFor(f *memberFacts, w workAt, repairing bool) comingReason {
	switch {
	case w.evidence == dispositionRetestPending:
		return comingRetest
	case repairing && w.routed():
		// the repair owner has it in the role the route would act from, whether
		// it moved back before writing its exit or repairs in place; routing it
		// again would drain and move a node mid-repair
		return comingRepairing
	case w.routed() || (repairing && w.evidence.exhausted()):
		return comingRouted
	case w.evidence == dispositionWaitRunning:
		return comingRunning
	case f.ourWorkInFlight():
		return comingInFlight
	case repairing:
		return comingRepairing
	}
	return ""
}

// liveVerdict is the live-state rung: reached says the platform decided the
// state, a launchable member falls through to the work it owes
func liveVerdict(f *memberFacts, w workAt) (memberVerdict, bool, error) {
	if f.Live == nil {
		return memberVerdict{}, false, nil
	}
	switch f.Live.Launchability {
	case NonLaunchable:
		return memberVerdict{State: stateIgnored, Ignored: ignoredExcluded, Owed: w.phase}, true, nil
	case Resolving:
		return memberVerdict{State: stateHeldByOthers, Owed: w.phase}, true, nil
	case Launchable:
		return memberVerdict{}, false, nil
	default:
		return memberVerdict{}, false, fmt.Errorf("member %s carries unknown launchability %q; refusing a producer bug", f.Hostname, f.Live.Launchability)
	}
}

// dueVerdict is the last rung: stranded refines due, work owed where its
// group no longer runs
func dueVerdict(f *memberFacts, w workAt) (memberVerdict, error) {
	switch {
	case !w.evidence.due():
		return memberVerdict{}, fmt.Errorf("member %s got unmapped disposition %q; refusing a producer bug", f.Hostname, w.evidence)
	case f.PeerPassedOn:
		return memberVerdict{State: stateStranded, Owed: w.phase}, nil
	case w.here:
		return memberVerdict{State: stateDue, Owed: w.phase}, nil
	default:
		return memberVerdict{State: stateComing, Coming: comingUpstream, Owed: w.phase}, nil
	}
}
