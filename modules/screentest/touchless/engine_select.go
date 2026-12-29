// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The readiness gate's composition: the reads and accounting that feed the
// pure gate — how one phase's launch membership is assembled and judged
package touchless

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// selectReady judges one phase's members from the tick's one record of each
// and hands the verdicts to the pure gate
//
//workflowcheck:ignore map ranges either feed sorted iteration or copy into keyed maps; no order is observable
func (m *Module) selectReady(ctx workflow.Context, tick *TickContext, phase phaseSpec, discovered *DiscoverResult) (*SelectResult, []NotificationCondition, error) {
	if err := requireOwnHandle("readiness gate", phase, tick, discovered); err != nil {
		return nil, nil, err
	}
	prerequisite, err := tick.spec.prerequisiteOf(phase)
	if err != nil {
		return nil, nil, err
	}
	members, err := m.members(ctx, tick, phase, discovered)
	if err != nil {
		return nil, nil, err
	}
	owedReasons := map[string]string{}
	for _, node := range discovered.Nodes {
		verdict, verdictErr := members.verdict(tick.spec, node.Hostname)
		if verdictErr != nil {
			return nil, nil, verdictErr
		}
		if prerequisite != nil && !verdict.owedHere(phase) {
			owedReasons[node.Hostname] = owedWorkReason(members.facts[node.Hostname].Walk, *prerequisite)
		}
	}
	thresholdOverrides := tick.thresholdOverridesByPhase[phase.Name]
	quorums := make(map[string]int, len(thresholdOverrides))
	for group, override := range thresholdOverrides {
		quorums[group] = override.MinNodes
	}
	accounted, err := planParticipantAccounting(tick.spec, phase, prerequisite, members.absent(), members.now)
	if err != nil {
		return nil, nil, err
	}
	overdue, err := members.overdue(tick.spec)
	if err != nil {
		return nil, nil, err
	}
	overdueByGroup, err := planOverdue(tick.spec, phase, overdue, members.now)
	if err != nil {
		return nil, nil, err
	}
	selected, conditions, err := selectReadyNodes(selectReadyNodesInput{
		phase:              phase,
		discovered:         discovered,
		verdicts:           members.verdicts,
		owedReasons:        owedReasons,
		participants:       accounted.participants,
		absentHolds:        accounted.holds,
		peersPast:          accounted.peersPast,
		upstreamComing:     accounted.upstreamComing,
		parkedUpstream:     accounted.parkedUpstream,
		thresholdOverrides: quorums,
	})
	if err != nil {
		return nil, nil, err
	}
	conditions = append(conditions, participantOverdueConditions(phase, overdueByGroup)...)
	// a threshold override whose group stays below its approved count still
	// applies; cohort-mismatch invalidation is the API layer's exit, never
	// the tick's
	selected.thresholdOverridesByGroup = thresholdOverrides
	logged := tick.loggedPhase(phase.Name)
	logged.conditions = append(logged.conditions, conditions...)
	return selected, conditions, nil
}

// phaseMembers is every member's facts at one judged phase, read once per
// tick so the gate, reconcile and settlement judge the same record
type phaseMembers struct {
	phase phaseSpec
	facts map[string]memberFacts
	refs  map[string]NodeRef
	// now is the phase's one repair clock
	now time.Time
	// sorted and indexed are built on first use
	sorted  []string
	indexed *membersIndex
	// verdicts is each member's classification, kept where it is first
	// computed so every reader of the member judges the same answer
	verdicts map[string]memberVerdict
}

// membersKey names one build: the phase judged, and the phase whose census,
// live reads and clock it took
type membersKey struct {
	judged pipeline.PhaseType
	at     pipeline.PhaseType
}

func (p *phaseMembers) verdict(spec *pipelineSpec, hostname string) (memberVerdict, error) {
	if v, judged := p.verdicts[hostname]; judged {
		return v, nil
	}
	f, known := p.facts[hostname]
	if !known {
		return memberVerdict{}, fmt.Errorf("member %s has no facts at %s; refusing a producer bug", hostname, p.phase.Name)
	}
	v, err := classifyMember(spec, p.phase, f, p.now)
	if err != nil {
		return memberVerdict{}, err
	}
	if p.verdicts == nil {
		p.verdicts = make(map[string]memberVerdict, len(p.facts))
	}
	p.verdicts[hostname] = v
	return v, nil
}

// setFacts replaces a located member's facts and drops its verdict, so no
// reader judges the member by facts it no longer has; a member the build
// never located would sit outside every scan of the sorted hostnames
func (p *phaseMembers) setFacts(hostname string, f memberFacts) error {
	if _, known := p.facts[hostname]; !known {
		return fmt.Errorf("member %s was never located at %s; refusing a producer bug", hostname, p.phase.Name)
	}
	p.facts[hostname] = f
	delete(p.verdicts, hostname)
	return nil
}

// membersIndex files the sorted hostnames by group, so a per-group reader does not rescan every member
type membersIndex struct {
	hostnames []string
	byGroup   map[string][]string
}

// hostnames is every member's hostname, sorted once: building a member set
// walks it in this order, and membership does not change after the build
func (p *phaseMembers) hostnames() []string {
	if p.sorted == nil {
		p.sorted = slices.Sorted(maps.Keys(p.facts))
	}
	return p.sorted
}

// index is built once; a writer that changes membership or a member's group calls reindex
func (p *phaseMembers) index() *membersIndex {
	if p.indexed != nil {
		return p.indexed
	}
	idx := &membersIndex{hostnames: p.hostnames(), byGroup: map[string][]string{}}
	for _, hostname := range idx.hostnames {
		group := p.facts[hostname].Group
		idx.byGroup[group] = append(idx.byGroup[group], hostname)
	}
	p.indexed = idx
	return idx
}

// a writer that regroups members after a read calls this, or the index keeps
// filing them under their old groups
func (p *phaseMembers) regroup() {
	p.indexed = nil
}

// a writer that adds or drops members calls this, so the sorted hostnames
// are rebuilt with the index
func (p *phaseMembers) reindex() {
	p.sorted, p.indexed = nil, nil
}

// all is every member, by hostname
func (p *phaseMembers) all() []memberFacts {
	hostnames := p.hostnames()
	out := make([]memberFacts, 0, len(hostnames))
	for _, hostname := range hostnames {
		out = append(out, p.facts[hostname])
	}
	return out
}

// overdue is every member whose repair outlived its wait at the judged phase,
// by hostname
func (p *phaseMembers) overdue(spec *pipelineSpec) ([]memberFacts, error) {
	var out []memberFacts
	for _, hostname := range p.hostnames() {
		verdict, err := p.verdict(spec, hostname)
		if err != nil {
			return nil, err
		}
		if verdict.overdueHere(p.phase) {
			out = append(out, p.facts[hostname])
		}
	}
	return out, nil
}

// absent is every member outside the phase's own role, by hostname
func (p *phaseMembers) absent() []memberFacts {
	hostnames := p.hostnames()
	count := 0
	for _, hostname := range hostnames {
		if !p.facts[hostname].Discovered {
			count++
		}
	}
	out := make([]memberFacts, 0, count)
	for _, hostname := range hostnames {
		if f := p.facts[hostname]; !f.Discovered {
			out = append(out, f)
		}
	}
	return out
}

// inGroup returns a copy, so a caller cannot reorder the index
func (p *phaseMembers) inGroup(group string) []string {
	filed := p.index().byGroup[group]
	return append(make([]string, 0, len(filed)), filed...)
}

// memberSeed is one member before its facts are read: who, the role it sits
// in, and discovery's live read of it when discovery made one
type memberSeed struct {
	NodeRef
	role string
	live *NodeClassification
	// owedOnly keeps an occupant only while its walk owes the judged phase
	owedOnly bool
}

// members is everyone the phase may judge, wherever they sit
func (m *Module) members(ctx workflow.Context, tick *TickContext, phase phaseSpec, discovered *DiscoverResult) (*phaseMembers, error) {
	census, err := m.phaseOccupants(ctx, tick, phase, discovered)
	if err != nil {
		return nil, err
	}
	seeds := make([]memberSeed, 0, len(discovered.Nodes))
	for i := range discovered.Nodes {
		seeds = append(seeds, memberSeed{NodeRef: discovered.Nodes[i].NodeRef, role: phase.Role, live: &discovered.Nodes[i]})
	}
	for _, hostname := range slices.Sorted(maps.Keys(tick.participation)) {
		if !census.discoveredSet[hostname] {
			seeds = append(seeds, memberSeed{NodeRef: tick.participation[hostname].NodeRef, role: census.roleByHostname[hostname]})
		}
	}
	for _, hostname := range census.misplaced() {
		_, participated := tick.participation[hostname]
		// handoff occupants stay their owners'
		if participated || census.handoffByHostname[hostname] || census.ids[hostname] == "" {
			continue
		}
		ref := NodeRef{Hostname: hostname, DatacenterNodeID: census.ids[hostname]}
		seeds = append(seeds, memberSeed{NodeRef: ref, role: census.roleByHostname[hostname], owedOnly: true})
	}
	return m.membersAt(ctx, tick, phase, phase, census.unplaced, seeds)
}

// prerequisiteMembers is the prerequisite's units as its gate groups them,
// read from this phase's census: its role's occupants, and every run row
// wherever it sits
func (m *Module) prerequisiteMembers(ctx workflow.Context, tick *TickContext, phase, prerequisite phaseSpec, census *occupantCensus) (*phaseMembers, error) {
	// every stray asks, so the seeds are built only on a memo miss
	if members, memoized := tick.memo.membersByPhase[membersKey{judged: prerequisite.Name, at: phase.Name}]; memoized {
		return members, nil
	}
	seeds := make([]memberSeed, 0)
	seeded := map[string]bool{}
	for _, hostname := range slices.Sorted(maps.Keys(census.roleByHostname)) {
		if census.roleByHostname[hostname] == prerequisite.Role && census.ids[hostname] != "" {
			ref := NodeRef{Hostname: hostname, DatacenterNodeID: census.ids[hostname]}
			seeds, seeded[hostname] = append(seeds, memberSeed{NodeRef: ref, role: prerequisite.Role}), true
		}
	}
	for _, hostname := range slices.Sorted(maps.Keys(tick.participation)) {
		where := census.roleByHostname[hostname]
		if census.discoveredSet[hostname] {
			where = phase.Role
		}
		if seeded[hostname] {
			continue
		}
		seeds = append(seeds, memberSeed{NodeRef: tick.participation[hostname].NodeRef, role: where})
	}
	return m.membersAt(ctx, tick, prerequisite, phase, census.unplaced, seeds)
}

// membersAt reads every seed's facts once per judged phase and census phase,
// so every reader of a member judges the same record; unplaced is the census's
// routed nodes in no placement
func (m *Module) membersAt(ctx workflow.Context, tick *TickContext, judged, at phaseSpec, unplaced map[string]bool, seeds []memberSeed) (*phaseMembers, error) {
	key := membersKey{judged: judged.Name, at: at.Name}
	if members, memoized := tick.memo.membersByPhase[key]; memoized {
		return members, nil
	}
	members, err := m.locateSeeds(ctx, tick, judged, unplaced, seeds)
	if err != nil {
		return nil, err
	}
	if err = m.readLive(ctx, tick, judged, at, members); err != nil {
		return nil, err
	}
	if err = m.readEvidenceHere(ctx, tick, members); err != nil {
		return nil, err
	}
	if err = stampGroups(members); err != nil {
		return nil, err
	}
	members.now = tick.repairNow(ctx, at.Name)
	if err = markPeerPassedOn(tick.spec, members); err != nil {
		return nil, err
	}
	tick.memo.membersByPhase[key] = members
	return members, nil
}

// locateSeeds builds each seed's facts: its role and walk and, for a
// discovered node that never ran here, the repair window an open
// remediation entry dates
func (m *Module) locateSeeds(ctx workflow.Context, tick *TickContext, judged phaseSpec, unplaced map[string]bool, seeds []memberSeed) (*phaseMembers, error) {
	refs := make([]NodeRef, 0, len(seeds))
	for _, seed := range seeds {
		refs = append(refs, seed.NodeRef)
	}
	walked, err := m.walkedByHostname(ctx, tick, refs)
	if err != nil {
		return nil, err
	}
	// a node that never ran here may still be in remediation, in place or away
	var bare []string
	bareSet := map[string]bool{}
	for _, seed := range seeds {
		if _, participated := tick.participation[seed.Hostname]; seed.role == judged.Role && !participated {
			bare = append(bare, seed.Hostname)
			bareSet[seed.Hostname] = true
		}
	}
	remediation, err := m.remediationEventsFor(ctx, tick, bare)
	if err != nil {
		return nil, err
	}
	members := &phaseMembers{phase: judged, facts: make(map[string]memberFacts, len(seeds)), refs: make(map[string]NodeRef, len(seeds))}
	records := map[string]*role{}
	// sorted here once: every later scan of the members walks this order
	names := make([]string, 0, len(seeds))
	for _, seed := range seeds {
		if seed.owedOnly && !walked[seed.Hostname].owes(judged) {
			continue
		}
		row, participated := tick.participation[seed.Hostname]
		// a node that never ran here is dated only by an open entry, and an exit
		// says nothing about a run it never made
		if events := remediation[seed.Hostname]; bareSet[seed.Hostname] && events.remediating() {
			row = withRepairWindow(runParticipant{}, events)
		}
		f := memberFacts{
			Hostname: seed.Hostname, Walk: walked[seed.Hostname], Live: seed.live, Unplaced: unplaced[seed.Hostname],
			Launched: tick.launchedAnywhere(seed.Hostname), Participated: participated, RepairWindowStart: row.RepairWindowStart, ReturnedAt: row.ReturnedAt, OpenRemediationEntry: row.OpenRemediationEntry,
		}
		if seed.role != "" {
			record, known := records[seed.role]
			if !known {
				declared, roleErr := tick.spec.roleFor(seed.role)
				if roleErr != nil {
					return nil, roleErr
				}
				record = &declared
				records[seed.role] = record
			}
			f.Located, f.Discovered = record, seed.role == judged.Role
		}
		members.facts[seed.Hostname], members.refs[seed.Hostname] = f, seed.NodeRef
		names = append(names, seed.Hostname)
	}
	slices.Sort(names)
	members.sorted = slices.Compact(names)
	return members, nil
}

// stampGroups files each member under its group at the judged unit; a
// vanished member has no place to be filed by
func stampGroups(members *phaseMembers) error {
	for _, hostname := range members.hostnames() {
		f := members.facts[hostname]
		if f.vanished() {
			continue
		}
		f.Group = groupOf(members.refs[hostname], members.phase.GroupingUnit)
		if err := members.setFacts(hostname, f); err != nil {
			return err
		}
	}
	members.regroup()
	return nil
}

// readLive reads the classification discovery would take for each member in a
// testing role, or in no placement, that discovery did not read, under the same
// BCM and lock overlay
func (m *Module) readLive(ctx workflow.Context, tick *TickContext, judged, at phaseSpec, members *phaseMembers) error {
	unread := make([]string, 0)
	for _, hostname := range members.hostnames() {
		f := members.facts[hostname]
		if f.Live == nil && ((f.Located != nil && f.Located.class == roleClassTesting) || f.Unplaced) {
			unread = append(unread, hostname)
		}
	}
	if len(unread) == 0 {
		return nil
	}
	classified, err := m.classifyMemo(ctx, tick, unread, at.Name, judged.GroupingUnit)
	if err != nil {
		return err
	}
	bcmUnavailable, lockHolders, err := platformHoldsFor(ctx, tick, at.Name, unread)
	if err != nil {
		return err
	}
	for _, hostname := range unread {
		// an occupant seen only by the census is placed by this read
		ref := members.refs[hostname]
		ref.Domain, ref.Rack = classified[hostname].Domain, classified[hostname].Rack
		members.refs[hostname] = ref
		f := members.facts[hostname]
		live, _, holder, locked := applyLiveOverlay(classified[hostname], bcmUnavailable, lockHolders)
		f.Live = &live
		if locked {
			f.Lock = &holder
		}
		if err = members.setFacts(hostname, f); err != nil {
			return err
		}
	}
	return nil
}

// readEvidenceHere folds the judged phase's own evidence for the members in
// its role; a superseded member still needs its own disposition here
func (m *Module) readEvidenceHere(ctx workflow.Context, tick *TickContext, members *phaseMembers) error {
	inRole := make([]NodeRef, 0, len(members.facts))
	for _, hostname := range members.hostnames() {
		if members.facts[hostname].Discovered {
			inRole = append(inRole, members.refs[hostname])
		}
	}
	if len(inRole) == 0 {
		return nil
	}
	_, snapshots, err := m.readPhaseSnapshots(ctx, tick, members.phase, inRole)
	if err != nil {
		return err
	}
	for _, snapshot := range snapshots {
		f := members.facts[snapshot.Hostname]
		f.Evidence = snapshot.Disposition
		if err = members.setFacts(snapshot.Hostname, f); err != nil {
			return err
		}
	}
	return nil
}

// markPeerPassedOn marks every member whose wider-than-node group has a peer
// passed on past the earlier phase the member owes; an ignored peer is out of
// the group's story
func markPeerPassedOn(spec *pipelineSpec, members *phaseMembers) error {
	hostnames := members.hostnames()
	// every verdict is read before any mark is written, so no peer is judged
	// by a mark another member just received
	ignored := map[string]bool{}
	for _, hostname := range hostnames {
		verdict, err := members.verdict(spec, hostname)
		if err != nil {
			return err
		}
		if verdict.State == stateIgnored {
			ignored[hostname] = true
		}
	}
	// a peer's answer depends only on the group and the phase the member owes,
	// so a group is scanned once per owed phase, not once per member
	type groupOwes struct {
		group string
		owed  pipeline.PhaseType
	}
	passedOn := map[groupOwes]bool{}
	byGroup := members.index().byGroup
	for _, hostname := range hostnames {
		f := members.facts[hostname]
		owed := &f.Walk
		if f.Group == "" || owed.Graduated || owed.owes(members.phase) || owed.Phase.GroupingUnit == groupingUnitNode {
			continue
		}
		key := groupOwes{group: f.Group, owed: owed.Phase.Name}
		answer, known := passedOn[key]
		if !known {
			for _, peer := range byGroup[f.Group] {
				if peerFacts := members.facts[peer]; !ignored[peer] && peerFacts.passedOn(spec, owed.Phase) {
					answer = true
					break
				}
			}
			passedOn[key] = answer
		}
		if f.PeerPassedOn == answer {
			continue
		}
		f.PeerPassedOn = answer
		if err := members.setFacts(hostname, f); err != nil {
			return err
		}
	}
	return nil
}
