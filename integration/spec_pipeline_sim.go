// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/mcs"
	mcsrender "github.com/dsx-ai-factory/remediation-orchestrator/mcs/render"
	"github.com/dsx-ai-factory/remediation-orchestrator/mcs/simcore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/touchless"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv/mcsenv"
)

const (
	specSimClusterID        = "sim-cluster-1"
	specSimResScreening     = "screening_reservation"
	specSimResMultirack     = "multirack_reservation"
	specSimResBreakfix      = "breakfix_reservation"
	specSimResHealthy       = "healthy_reservation"
	specSimResUnhealthy     = "unhealthy_reservation"
	specSimResDebug         = "debug_reservation"
	specSimResTriage        = "triage_reservation"
	specSimMinNodes         = 4
	specSimNodeSuiteScript  = "node_suite.star"
	specSimGroupSuiteScript = "group_suite.star"
)

// specSimTest is one test's run identity, matching the spec's suite
// declaration so the engine's evidence reads find the seeded rows
type specSimTest struct {
	script   string
	workflow string
}

// the four suite members the pipeline scenarios seed evidence against, named
// after the phase that runs them
var (
	specSimSNST = specSimTest{script: specSimNodeSuiteScript, workflow: "snst_phase"}
	specSimMNST = specSimTest{script: specSimNodeSuiteScript, workflow: "mnst_phase"}
	specSimMRST = specSimTest{script: specSimGroupSuiteScript, workflow: "multi_rack_screen_test"}
	specSimWLST = specSimTest{script: specSimGroupSuiteScript, workflow: "workload_screen_test_nemo_only"}
)

// specSimNodeSuiteStarlark registers always-passing SNST/MNST validators under
// the node suite script; failure evidence is seeded, never produced by a
// validator, so every launched run resolves deterministically
const specSimNodeSuiteStarlark = `
def snst_phase(node_group):
    """
    Validate a group of nodes for the SNST phase.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "",
        "known_bad_nodes": {},
    }

def mnst_phase(node_group):
    """
    Validate a group of nodes for the MNST phase.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "",
        "known_bad_nodes": {},
    }

screentest.validator(register_workflow(snst_phase))
screentest.validator(register_workflow(mnst_phase))
`

type specSimCluster struct {
	cluster *mcs.ClusterState
	// a real reservation exists before any node occupies it, and the role
	// contract check must see an empty one as live
	declaredReservations []string
	naming               specSimNaming
	// pinned keeps each node's Slurm state from before setStateOverride, so
	// clearStateOverride can restore it
	pinned map[string]mcs.NodeState
	// fakeLaunchOver, when positive, makes the launch gate record launches
	// over that many nodes instead of executing them, so a scenario with
	// domain-sized waves settles each one's outcome itself
	fakeLaunchOver int
	fakeMu         sync.Mutex
	fakeLaunches   []specSimFakeLaunch
}

type specSimFakeLaunch struct {
	Workflow string
	Nodes    []string
	Tags     []string
}

func (s *specSimCluster) takeFakeLaunches() []specSimFakeLaunch {
	s.fakeMu.Lock()
	defer s.fakeMu.Unlock()
	out := s.fakeLaunches
	s.fakeLaunches = nil
	return out
}

// every declared reservation is created up front, as on a real cluster where
// it predates any node the pipeline moves through it
func newSpecSimCluster(t *testing.T, declaredReservations ...string) *specSimCluster {
	cluster := mcs.NewClusterState()
	cluster.SetClusterID(specSimClusterID)
	sim := &specSimCluster{
		cluster:              cluster,
		declaredReservations: declaredReservations,
		naming:               specSimDefaultNaming,
		pinned:               map[string]mcs.NodeState{},
	}
	for _, reservation := range declaredReservations {
		if err := sim.ensureReservation(reservation); err != nil {
			t.Fatal(err)
		}
	}
	return sim
}

// specSimPlaceholderPrefix names the one node each sim reservation is created
// with: the simulator refuses removing a reservation's last node, as slurmctld
// does. The hostname sits outside the node naming pattern, so the population
// read drops it like a non-compute host
const specSimPlaceholderPrefix = "cpu-placeholder-"

func (s *specSimCluster) ensureReservation(reservation string) error {
	if _, ok := s.cluster.GetReservation(reservation); ok {
		return nil
	}
	placeholder := specSimPlaceholderPrefix + reservation
	s.cluster.AddNode(placeholder)
	command := fmt.Sprintf("scontrol create reservation=%s nodes=%s", reservation, placeholder)
	if _, err := s.cluster.ResolveCommand(placeholder, command); err != nil {
		return fmt.Errorf("spec sim: create reservation %s: %w", reservation, err)
	}
	return nil
}

// setStateOverride pins the node's scontrol state to tokens, base state first
// (ALLOCATED, DOWN, IDLE, ...), for shapes no simulated command mints: LLMB's
// IDLE+DRAIN+RESERVED, PLANNED, an unknown token. Reservation membership
// still adds RESERVED, as slurmctld reports it, and MAINT comes the way
// slurmctld produces it: membership in a maintenance reservation. The pin is
// read back as scontrol renders it, so a token the cluster cannot present
// fails the fixture instead of passing the scenario over a state it never saw
func (s *specSimCluster) setStateOverride(t *testing.T, nodeID string, tokens []string) {
	t.Helper()
	node, ok := s.cluster.GetNode(nodeID)
	if !ok {
		t.Fatalf("spec sim: node %q not found", nodeID)
	}
	if _, already := s.pinned[nodeID]; !already {
		s.pinned[nodeID] = node
	}
	state := mcs.SlurmState(strings.ToLower(tokens[0]))
	if tokens[0] == "ALLOCATED" {
		state = mcs.SlurmAlloc
	}
	flags := make([]mcs.SlurmFlag, 0, len(tokens)-1)
	want := []string{tokens[0]}
	for _, token := range tokens[1:] {
		if token == string(mcs.SlurmFlagMaint) {
			s.joinMaintenance(t, nodeID)
			want = append(want, "MAINTENANCE")
			continue
		}
		flags = append(flags, mcs.SlurmFlag(token))
		want = append(want, token)
	}
	if err := s.cluster.SetNodeSlurmState(nodeID, state, flags); err != nil {
		t.Fatalf("pin node %s state %v: %v", nodeID, tokens, err)
	}
	pinned, _ := s.cluster.GetNode(nodeID)
	if got := mcsrender.SlurmStateParts(pinned); !slices.Equal(slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(append(want, "RESERVED")))) &&
		!slices.Equal(slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(want))) {
		t.Fatalf("spec sim: node %s renders %v, the fixture pinned %v", nodeID, got, tokens)
	}
}

// specSimMaintReservation is the maintenance reservation a MAINT pin joins
const specSimMaintReservation = "spec_sim_maintenance"

// joinMaintenance adds the node to the maintenance reservation, creating it
// with the MAINT flag on first use
func (s *specSimCluster) joinMaintenance(t *testing.T, nodeID string) {
	t.Helper()
	if _, ok := s.cluster.GetReservation(specSimMaintReservation); !ok {
		command := fmt.Sprintf("scontrol create reservation=%s nodes=%s flags=maint", specSimMaintReservation, nodeID)
		if _, err := s.cluster.ResolveCommand(nodeID, command); err != nil {
			t.Fatalf("spec sim: create maintenance reservation: %v", err)
		}
		return
	}
	s.joinReservation(t, nodeID, specSimMaintReservation)
}

// clearStateOverride restores the state the node had before its first pin
func (s *specSimCluster) clearStateOverride(t *testing.T, nodeID string) {
	t.Helper()
	before, ok := s.pinned[nodeID]
	if !ok {
		t.Fatalf("spec sim: node %q has no pinned state to clear", nodeID)
	}
	delete(s.pinned, nodeID)
	flags := make([]mcs.SlurmFlag, 0, len(before.SlurmFlags))
	for flag, set := range before.SlurmFlags {
		if set {
			flags = append(flags, flag)
		}
	}
	if err := s.cluster.SetNodeSlurmState(nodeID, before.SlurmState, flags); err != nil {
		t.Fatalf("restore node %s state: %v", nodeID, err)
	}
}

type specSimNaming struct {
	pattern                           string
	domainGroup, rackGroup, nodeGroup int
}

// the reservation placeholders carry underscores and miss the rule, so the
// population read drops them
var specSimDefaultNaming = specSimNaming{
	pattern:     `^([a-z0-9]+)-(?:(rack[0-9]+)-)?([a-z0-9-]+)$`,
	domainGroup: 1, rackGroup: 2, nodeGroup: 3,
}

func (n specSimNaming) config() string {
	rackGroup := n.rackGroup
	if rackGroup == 0 {
		rackGroup = n.domainGroup
	}
	return fmt.Sprintf(`
[rack_naming_pattern]
node_id_pattern = '%s'
domain_name_match_group = %d
rack_name_match_group = %d
node_index_match_group = %d
nodes_per_rack = 1000
`, n.pattern, n.domainGroup, rackGroup, n.nodeGroup)
}

func (n specSimNaming) requireNamed(t *testing.T, id, domain, rack string) {
	t.Helper()
	match := regexp.MustCompile(n.pattern).FindStringSubmatch(id)
	if match == nil {
		t.Fatalf("spec sim: node %q misses the naming rule %s", id, n.pattern)
	}
	gotRack := ""
	if n.rackGroup > 0 {
		gotRack = match[n.rackGroup]
	}
	if match[n.domainGroup] != domain || gotRack != rack {
		t.Fatalf("spec sim: node %q names domain %q rack %q, the fixture means %q/%q", id, match[n.domainGroup], gotRack, domain, rack)
	}
}

func (s *specSimCluster) addNode(t *testing.T, id, domain, reservation string) {
	t.Helper()
	s.naming.requireNamed(t, id, domain, "")
	s.addNodeNamed(t, id, domain, reservation)
}

func (s *specSimCluster) addNodeNamed(t *testing.T, id, domain, reservation string) {
	t.Helper()
	s.cluster.AddNode(id)
	if err := s.cluster.SetNodeDomain(id, domain); err != nil {
		t.Fatalf("set node %s domain %s: %v", id, domain, err)
	}
	if reservation == "" {
		return
	}
	if err := s.ensureReservation(reservation); err != nil {
		t.Fatal(err)
	}
	command := fmt.Sprintf("scontrol update reservation=%s nodes+=%s", reservation, id)
	if _, err := s.cluster.ResolveCommand(id, command); err != nil {
		t.Fatalf("add node %s to reservation %s: %v", id, reservation, err)
	}
}

func (s *specSimCluster) node(t *testing.T, id string) mcs.NodeState {
	t.Helper()
	node, ok := s.cluster.GetNode(id)
	if !ok {
		t.Fatalf("spec sim: node %q not found", id)
	}
	return node
}

func (s *specSimCluster) scontrol(t *testing.T, id, command string) {
	t.Helper()
	if _, err := s.cluster.ResolveCommand(id, command); err != nil {
		t.Fatalf("spec sim: %s: %v", command, err)
	}
}

func (s *specSimCluster) reservationsOf(t *testing.T, id string) []string {
	t.Helper()
	return simReservationNames(s.node(t, id).Reservations)
}

func (s *specSimCluster) requireOnlyReservation(t *testing.T, id, want string) {
	t.Helper()
	got := s.reservationsOf(t, id)
	if len(got) != 1 || got[0] != want {
		t.Errorf("node %s reservations = %v, want only %q", id, got, want)
	}
}

func (s *specSimCluster) allInReservation(t *testing.T, nodeIDs []string, want string) bool {
	t.Helper()
	for _, nodeID := range nodeIDs {
		got := s.reservationsOf(t, nodeID)
		if len(got) != 1 || got[0] != want {
			return false
		}
	}
	return true
}

func (s *specSimCluster) isDrained(t *testing.T, id string) bool {
	t.Helper()
	node := s.node(t, id)
	return node.SlurmState == mcs.SlurmDrained || node.SlurmFlags[mcs.SlurmFlagDrain]
}

func (s *specSimCluster) drainReason(t *testing.T, id string) string {
	t.Helper()
	return s.node(t, id).DrainReason
}

func (s *specSimCluster) slurmState(t *testing.T, id string) mcs.SlurmState {
	t.Helper()
	return s.node(t, id).SlurmState
}

func (s *specSimCluster) setSlurmState(t *testing.T, id, state string) {
	t.Helper()
	s.scontrol(t, id, fmt.Sprintf("scontrol update NodeName=%s state=%s", id, state))
}

func (s *specSimCluster) drainNode(t *testing.T, id, reason string) {
	t.Helper()
	s.scontrol(t, id, fmt.Sprintf("scontrol update NodeName=%s state=DRAIN reason=%q", id, reason))
}

func (s *specSimCluster) resumeNode(t *testing.T, id string) {
	t.Helper()
	s.setSlurmState(t, id, "RESUME")
}

// joinReservation adds the node on top of its memberships, the way an
// operator's foreign reservation overlaps a pen
func (s *specSimCluster) joinReservation(t *testing.T, id, reservation string) {
	t.Helper()
	if err := s.ensureReservation(reservation); err != nil {
		t.Fatal(err)
	}
	s.scontrol(t, id, fmt.Sprintf("scontrol update reservation=%s nodes+=%s", reservation, id))
}

// moveNode leaves the node in reservation alone; an empty reservation leaves
// it in none
func (s *specSimCluster) moveNode(t *testing.T, id, reservation string) {
	t.Helper()
	if reservation != "" {
		if err := s.ensureReservation(reservation); err != nil {
			t.Fatal(err)
		}
	}
	for _, old := range s.reservationsOf(t, id) {
		s.scontrol(t, id, fmt.Sprintf("scontrol update reservation=%s nodes-=%s", old, id))
	}
	if reservation != "" {
		s.scontrol(t, id, fmt.Sprintf("scontrol update reservation=%s nodes+=%s", reservation, id))
	}
}

func specSimDomainOf(node string) string {
	domain, _, _ := strings.Cut(node, "-")
	return domain
}

// addNodeWithRack adds a node the way addNode does and names its rack; addNode
// alone leaves the rack unset, the topology a rack-unit phase cannot classify
func (s *specSimCluster) addNodeWithRack(t *testing.T, id, domain, rack, reservation string) {
	t.Helper()
	s.naming.requireNamed(t, id, domain, rack)
	s.addNodeNamed(t, id, domain, reservation)
	if err := s.cluster.SetNodeRack(id, rack); err != nil {
		t.Fatalf("set node %s rack %s: %v", id, rack, err)
	}
}

// addSpecSimRack adds count nodes to one rack within a domain, named
// <domain>-<rack>-node<N> so the default naming rule resolves both labels
func addSpecSimRack(t *testing.T, sim *specSimCluster, domain, rack, reservation string, count int) []string {
	t.Helper()
	nodes := make([]string, 0, count)
	for n := 1; n <= count; n++ {
		id := fmt.Sprintf("%s-%s-node%d", domain, rack, n)
		sim.addNodeWithRack(t, id, domain, rack, reservation)
		nodes = append(nodes, id)
	}
	return nodes
}

func addSpecSimDomain(t *testing.T, sim *specSimCluster, domain, reservation string, count int) []string {
	t.Helper()
	nodes := make([]string, 0, count)
	for n := 1; n <= count; n++ {
		id := fmt.Sprintf("%s-node%d", domain, n)
		sim.addNode(t, id, domain, reservation)
		nodes = append(nodes, id)
	}
	return nodes
}

// the assembly is complete without running the metrics module
type specSimMetrics struct{}

func (specSimMetrics) Increment(workflow.Context, string, map[string]string) error { return nil }

type specSimRoleBinding struct {
	reservation string
	intake      string
	hasIntake   bool
}

var specSimRoleTable = map[string]specSimRoleBinding{
	"screening": {reservation: specSimResScreening},
	"multirack": {reservation: specSimResMultirack},
	"breakfix":  {reservation: specSimResBreakfix, intake: "quiesced", hasIntake: true},
	"healthy":   {reservation: specSimResHealthy, intake: "none", hasIntake: true},
	"unhealthy": {reservation: specSimResUnhealthy, intake: "none", hasIntake: true},
	"debug":     {reservation: specSimResDebug, intake: "none", hasIntake: true},
	"triage":    {reservation: specSimResTriage, intake: "none", hasIntake: true},
}

// role_bindings coverage is exact, so a spec whose failure route varies between
// scenarios renders a block for just its roles instead of sharing one padded
// with every known role
func specSimBindingsBlock(t *testing.T, roles ...string) string {
	t.Helper()
	roleBindings := make([]string, 0, len(roles))
	intakePolicy := make([]string, 0, len(roles))
	for _, role := range roles {
		binding, ok := specSimRoleTable[role]
		if !ok {
			t.Fatalf("specSimBindingsBlock: role %q has no reservation binding", role)
		}
		roleBindings = append(roleBindings, fmt.Sprintf("%q: %q", role, binding.reservation))
		if binding.hasIntake {
			intakePolicy = append(intakePolicy, fmt.Sprintf("%q: %q", role, binding.intake))
		}
	}
	return fmt.Sprintf(`"bindings": {
        "role_bindings": {%s},
        "role_intake_policy": {%s},
        "notification_channel": "#screentest-spec-harness",
    },`, strings.Join(roleBindings, ", "), strings.Join(intakePolicy, ", "))
}

func specSimPipelineConfig(t *testing.T, roles ...string) touchless.ModuleConfig {
	t.Helper()
	for _, role := range roles {
		if _, ok := specSimRoleTable[role]; !ok {
			t.Fatalf("specSimPipelineConfig: role %q has no reservation binding", role)
		}
	}
	return touchless.ModuleConfig{Platform: touchless.PlatformSlurm}
}

type specSimScript struct {
	name   string
	source string
}

// specSimNodeRegistry is the registry read the engine consumes, so a scenario
// can substitute a failing registry for the loaded module
type specSimNodeRegistry interface {
	ListNodeIDs(ctx workflow.Context, args noderegistry.ListNodeIDsArgs) ([]noderegistry.HostnameNodeID, error)
}

type specSimHarness struct {
	config  touchless.ModuleConfig
	scripts []specSimScript
	// nil fields keep the loaded registry, the managerless all-clear manager
	// health, and an unrecorded notification seam
	registry specSimNodeRegistry
	// wrapPlatform lets a scenario observe the engine's platform writes
	wrapPlatform  func(touchless.SlurmAPI) touchless.SlurmAPI
	bcm           touchless.BCMCapability
	notifications *specSimNotificationRecorder
	extra         []TestOption
}

// the touchless module is built in the pre-worker hook because it wraps the
// loader-built screentest module, which exists only after module loading
func setupSpecSimEnv(t *testing.T, sim *specSimCluster, harness specSimHarness) *TestEnvironment {
	t.Helper()
	opts, assemble := specSimEngineOptions(t, sim, harness)
	mcsrender.RegisterDefaults(sim.cluster)
	cluster := &mcsenv.Cluster{State: sim.cluster, SyncInterval: "1s"}
	opts = append(opts, func(env *TestEnvironment) {
		env.Simulators["ssh"] = &mcsenv.Bridge{Handler: simcore.NewClusterCommandHandler(sim.cluster), Logger: slogt.New(t)}
		env.Simulators["mcs"] = cluster
		env.Config.ActivityHook = mcsenv.SyncOnWait(func(context.Context, string, int32, []any) error { return nil })
	},
		WithAdditionalConfig("slurm", sim.naming.config()),
		// every engine read syncs the slurm cache, so a scenario of a dozen
		// ticks outlasts the default environment lifetime
		WithTimeout(specSimEnvTimeout),
		// mcsenv.Cluster.SeedRegistry would register every MCS node, the
		// reservation placeholders included, and collide with the scenario's
		// own SeedRegistryNodes; only the scontrol control row is seeded here
		WithSetupEnvBeforeWorkerStartHook(func(env *TestEnvironment) error {
			if err := seedSpecSimControlRow(env, sim.cluster.ClusterID()); err != nil {
				return err
			}
			return assemble(env)
		}),
	)
	opts = append(opts, harness.extra...)
	env := NewTestEnvironment(t, opts...)
	if err := mcsenv.Sync(env.ctx, env.TemporalService.GetClient()); err != nil {
		t.Fatalf("first Slurm sync: %v", err)
	}
	return env
}

const specSimEnvTimeout = 10 * time.Minute

func seedSpecSimControlRow(env *TestEnvironment, clusterID string) error {
	if _, err := env.Pool.Exec(env.Context(), `
		INSERT INTO datacenter_nodes (datacenter_node_id, cluster_id, hostname, tags, sync_status, last_synced_at, synced_by)
		VALUES (@id, @cluster_id, @id, @tags, 'current', now(), 'mcs')`,
		pgx.NamedArgs{"id": simcore.ControlNode, "cluster_id": clusterID, "tags": []string{"scontrol"}}); err != nil {
		return fmt.Errorf("register scontrol control node: %w", err)
	}
	return nil
}

func specSimEngineOptions(t *testing.T, sim *specSimCluster, harness specSimHarness) ([]TestOption, func(*TestEnvironment) error) {
	t.Helper()
	webhookURL, webhookPosts := specSimNotificationWebhook(t)
	if harness.notifications != nil {
		harness.notifications.webhookPosts = webhookPosts
	}
	opts := []TestOption{
		WithClusterIDTestOption(specSimClusterID),
		WithModuleConfig("screentest", ""),
		WithModuleConfig("noderegistry", ""),
		WithModuleConfig("testing", ""),
		// a configured sender lets the notification dedup row commit, as in
		// production, instead of rolling back every send
		WithModuleConfig("slack", fmt.Sprintf(`
[channels]
"#screentest-spec-harness" = %q
`, webhookURL)),
	}
	// a spec binds its roles to reservations from specSimRoleTable; each one a
	// script names must exist before the engine moves a node into it
	for _, binding := range specSimRoleTable {
		for _, script := range harness.scripts {
			if strings.Contains(script.source, fmt.Sprintf("%q", binding.reservation)) {
				if err := sim.ensureReservation(binding.reservation); err != nil {
					t.Fatal(err)
				}
				break
			}
		}
	}
	engineScripts := 0
	for _, script := range harness.scripts {
		name, source := script.name, script.source
		if strings.HasSuffix(name, "_engine.star") {
			engineScripts++
			name, source = pipeline.TouchlessPipelineScriptName, specSimLiveEngineSource(source)
			if script.name == specRackEngineScript {
				source = strings.ReplaceAll(source, pipeline.TouchlessPipelineEntrypointName, pipeline.TouchlessPipelineSpecEntrypointName)
			}
		}
		opts = append(opts, WithScript(name, source))
	}
	if engineScripts > 1 {
		t.Fatalf("harness registers %d engine scripts; each runs as the live pipeline's one script", engineScripts)
	}
	assemble := func(env *TestEnvironment) error {
		screentestAny, ok := env.LoadedModules.GetModule("screentest")
		if !ok {
			return fmt.Errorf("screentest module not loaded")
		}
		screentestMod, ok := screentestAny.(*screentest.Module)
		if !ok {
			return fmt.Errorf("screentest module has unexpected type %T", screentestAny)
		}
		registryAny, ok := env.LoadedModules.GetModule("noderegistry")
		if !ok {
			return fmt.Errorf("noderegistry module not loaded")
		}
		registryMod, ok := registryAny.(*noderegistry.Module)
		if !ok {
			return fmt.Errorf("noderegistry module has unexpected type %T", registryAny)
		}
		historyAny, ok := env.LoadedModules.GetModule("history")
		if !ok {
			return fmt.Errorf("history module not loaded")
		}
		historyMod, ok := historyAny.(*history.Module)
		if !ok {
			return fmt.Errorf("history module has unexpected type %T", historyAny)
		}
		slurmAny, ok := env.LoadedModules.GetModule("slurm")
		if !ok {
			return fmt.Errorf("slurm module not loaded")
		}
		slurmMod, ok := slurmAny.(*slurm.Module)
		if !ok {
			return fmt.Errorf("slurm module has unexpected type %T", slurmAny)
		}
		platform := touchless.NewSlurmModuleAPI(slurmMod)
		if harness.wrapPlatform != nil {
			platform = harness.wrapPlatform(platform)
		}
		seam := screentest.TouchlessSeam{Module: screentestMod}
		gate := specSimLaunchGate{TouchlessSeam: seam, sim: sim}
		var registry specSimNodeRegistry = registryMod
		if harness.registry != nil {
			registry = harness.registry
		}
		bcm := touchless.AllClearBCM()
		if harness.bcm != nil {
			bcm = harness.bcm
		}
		var engine *touchless.Module
		var err error
		if harness.notifications != nil {
			harness.notifications.specSimLaunchGate = gate
			engine, err = touchless.NewSimPipeline(harness.config, platform, harness.notifications, registry, specSimMetrics{}, historyMod, bcm)
		} else {
			engine, err = touchless.NewSimPipeline(harness.config, platform, gate, registry, specSimMetrics{}, historyMod, bcm)
		}
		if err != nil {
			return fmt.Errorf("assemble sim touchless module: %w", err)
		}
		env.Runtime.LoadModules(scriptrt.NewModules(scriptrt.WithModule("touchless", engine)))
		return nil
	}
	return opts, assemble
}

func specSimTenantContext(t *testing.T) context.Context {
	t.Helper()
	return tenantcontext.WithTenantUUIDInContext(t.Context(), tenant.DefaultTenantUUID.String())
}

// an unscoped pipeline deliberately reads an empty population; written through
// the store because the operator API requires a caller identity no test workflow carries
func scopeSpecSimPipeline(t *testing.T, env *TestEnvironment, nodeIDFilter string) {
	t.Helper()
	scopeSpecSimPipelineForScope(t, env, pipeline.TouchlessPipelineScope(), nodeIDFilter)
}

// scopeSpecSimPipelineForScope is scopeSpecSimPipeline for a family that runs
// under another scope
func scopeSpecSimPipelineForScope(t *testing.T, env *TestEnvironment, scope pipeline.PipelineScope, nodeIDFilter string) {
	t.Helper()
	registerSpecSimPipeline(t, env, scope)
	if _, err := pipeline.SetPipelineEligibleNodesFilter(specSimTenantContext(t), env.Pool, "integration-test", pipeline.SetPipelineEligibleNodesFilterArgs{
		Scope:        scope,
		NodeIDFilter: nodeIDFilter,
		Reason:       "mcs spec harness scope",
	}); err != nil {
		t.Fatalf("seed eligible-node filter: %v", err)
	}
}

// Run the scenario's first live tick while its unset filter selects no nodes.
// Later filter updates can use the spec that tick registered.
func registerSpecSimPipeline(t *testing.T, env *TestEnvironment, scope pipeline.PipelineScope) {
	t.Helper()
	phases, err := pipeline.RegisteredSpecPhases(specSimTenantContext(t), env.Pool, scope)
	if err != nil {
		t.Fatal(err)
	}
	if phases != nil {
		return
	}
	run := env.RunWorkflow(scope.ScriptName, scope.EntrypointName, map[string]any{"entry": "run_tick", "args": map[string]any{}})
	if run == nil {
		t.Fatalf("initial tick for %s/%s was rejected", scope.ScriptName, scope.EntrypointName)
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("initial tick for %s/%s: %v", scope.ScriptName, scope.EntrypointName, err)
	}
}

func specSimLastTransitions(t *testing.T, env *TestEnvironment, nodes []string) map[string]pipeline.NodeLastTransition {
	t.Helper()
	return specSimLastTransitionsForScope(t, env, pipeline.TouchlessPipelineScope(), nodes)
}

func specSimLastTransitionsForScope(t *testing.T, env *TestEnvironment, scope pipeline.PipelineScope, nodes []string) map[string]pipeline.NodeLastTransition {
	t.Helper()
	transitions, err := pipeline.GetNodeLastTransitions(specSimTenantContext(t), env.Pool, pipeline.GetNodeLastTransitionsArgs{
		Scope:             scope,
		DatacenterNodeIDs: nodes,
		ApplyResets:       true,
	})
	if err != nil {
		t.Fatalf("read node transitions: %v", err)
	}
	byNode := map[string]pipeline.NodeLastTransition{}
	for _, transition := range transitions {
		byNode[transition.DatacenterNodeID] = transition
	}
	return byNode
}

// specSimLaunchGate enforces the platform rule that a job allocates against a
// single reservation, so an engine regression composing a cross-reservation
// cohort fails the scenario instead of passing in a looser sim
type specSimLaunchGate struct {
	screentest.TouchlessSeam
	sim *specSimCluster
}

// LaunchScreenTests gates each request and sends the requests it neither
// refuses nor fakes to the real module in one call, answering every request
// in request order
//
//workflowcheck:ignore reads shared sim state in place of a real launch gate; tests never replay
func (g specSimLaunchGate) LaunchScreenTests(ctx workflow.Context, call pipeline.LaunchScreenTestsCall) []pipeline.LaunchScreenTestResult {
	results := make([]pipeline.LaunchScreenTestResult, len(call.Requests))
	gated, err := simRecorded(ctx, func() ([]pipeline.LaunchScreenTestResult, error) {
		out := make([]pipeline.LaunchScreenTestResult, len(call.Requests))
		for i, req := range call.Requests {
			// a dispatch request builds its contract from the real gate's accepted nodes
			workflowName := req.WorkflowName
			if req.Dispatch != nil {
				workflowName = ""
			}
			fakeID, err := g.sim.gateLaunch(req.Hostnames, req.Tags, workflowName)
			switch {
			case err != nil:
				out[i] = pipeline.LaunchScreenTestResult{Kind: pipeline.LaunchScreenTestErrored, Error: err.Error()}
			case fakeID != "":
				out[i] = pipeline.LaunchScreenTestResult{Kind: pipeline.LaunchScreenTestLaunched, WorkflowID: fakeID}
			}
		}
		return out, nil
	})
	if err != nil {
		for i := range results {
			results[i] = pipeline.LaunchScreenTestResult{Kind: pipeline.LaunchScreenTestUnknown, Error: err.Error()}
		}
		return results
	}
	passed := call
	passed.Requests = nil
	var sent []int
	for i, result := range gated {
		if result.Kind != "" {
			results[i] = result
			continue
		}
		passed.Requests = append(passed.Requests, call.Requests[i])
		sent = append(sent, i)
	}
	if len(sent) == 0 {
		return results
	}
	answered := g.TouchlessSeam.LaunchScreenTests(ctx, passed)
	for k, i := range sent {
		if len(answered) != len(sent) {
			results[i] = pipeline.LaunchScreenTestResult{Kind: pipeline.LaunchScreenTestUnknown, Error: fmt.Sprintf("launch call answered %d results for %d requests", len(answered), len(sent))}
			continue
		}
		results[i] = answered[k]
	}
	return results
}

// gateLaunch refuses a cohort that spans reservations and, for a launch over
// fakeLaunchOver, records it in place of starting it and returns its fake
// workflow ID. An empty workflowName marks a launch that must reach the real
// gate
func (s *specSimCluster) gateLaunch(hostnames, tags []string, workflowName string) (string, error) {
	if err := s.requireSingleReservationCohort(hostnames); err != nil {
		return "", err
	}
	if workflowName == "" || s.fakeLaunchOver <= 0 || len(hostnames) <= s.fakeLaunchOver {
		return "", nil
	}
	// a faked launch skips the real gate, so its tag cap is checked here
	if len(tags) > screentest.MaxTagsPerRun {
		return "", fmt.Errorf("launch composes %d run tags; at most %d fit a run", len(tags), screentest.MaxTagsPerRun)
	}
	s.fakeMu.Lock()
	defer s.fakeMu.Unlock()
	nodes := slices.Clone(hostnames)
	slices.Sort(nodes)
	s.fakeLaunches = append(s.fakeLaunches, specSimFakeLaunch{Workflow: workflowName, Nodes: nodes, Tags: slices.Clone(tags)})
	return "fake-" + workflowName, nil
}

func (s *specSimCluster) requireSingleReservationCohort(hostnames []string) error {
	var common map[string]bool
	for _, hostname := range hostnames {
		node, ok := s.cluster.GetNode(hostname)
		if !ok {
			return fmt.Errorf("spec sim launch gate: node %q not found", hostname)
		}
		names := simReservationNames(node.Reservations)
		if common == nil {
			common = map[string]bool{}
			for _, name := range names {
				common[name] = true
			}
			continue
		}
		next := map[string]bool{}
		for _, name := range names {
			if common[name] {
				next[name] = true
			}
		}
		common = next
	}
	if len(hostnames) > 0 && len(common) == 0 {
		return fmt.Errorf("spec sim launch gate: cohort %v spans reservations; a job allocates against a single reservation", hostnames)
	}
	return nil
}

func simReservationNames(reservations map[string]bool) []string {
	out := make([]string, 0, len(reservations))
	for reservation, enabled := range reservations {
		if enabled {
			out = append(out, reservation)
		}
	}
	slices.Sort(out)
	return out
}

// simRecorded runs a live sim read or mutation once and records its outcome
// in history, so a replay (query on a closed run, cache eviction) reads the
// recorded value instead of re-running against the live sim
func simRecorded[T any](ctx workflow.Context, fn func() (T, error)) (T, error) {
	type outcome struct {
		V   T
		Err string
	}
	var got outcome
	if err := workflow.SideEffect(ctx, func(workflow.Context) any {
		v, err := fn()
		o := outcome{V: v}
		if err != nil {
			o.Err = err.Error()
		}
		return o
	}).Get(&got); err != nil {
		var zero T
		return zero, err
	}
	if got.Err != "" {
		return got.V, fmt.Errorf("%s", got.Err)
	}
	return got.V, nil
}

var specSimEngineEntryPattern = regexp.MustCompile(`(?m)^register_workflow\((\w+)\)$`)

// begin_tick resolves its scope from the running workflow, so a tick must run as
// the registered workflow to judge under the live scope
func specSimLiveEngineSource(source string) string {
	entries := []string{`"run_tick": run_tick`}
	if strings.Contains(source, "def run_tick(stagger_seconds):") {
		entries[0] = `"run_tick": lambda: run_tick(stagger_seconds = 1)`
	}
	for _, match := range specSimEngineEntryPattern.FindAllStringSubmatch(source, -1) {
		entries = append(entries, fmt.Sprintf("%q: %s", match[1], match[1]))
	}
	return source + fmt.Sprintf(`
def %s(entry, args):
    """
    Run one of this scenario's entries as the live pipeline's workflow.

    Args:
        entry: string, the scenario entry to run.
        args: dict[string:any], the entry's keyword arguments.
    """
    {%s}[entry](**args)

register_workflow(%s)
`, pipeline.TouchlessPipelineEntrypointName, strings.Join(entries, ", "), pipeline.TouchlessPipelineEntrypointName)
}

func runSpecSimEntry(env *TestEnvironment, entry string, args map[string]any) client.WorkflowRun {
	if args == nil {
		args = map[string]any{}
	}
	return env.RunWorkflow(pipeline.TouchlessPipelineScriptName, pipeline.TouchlessPipelineEntrypointName,
		map[string]any{"entry": entry, "args": args})
}

func specSimEvidenceBase() time.Time {
	return time.Now().UTC().Add(-time.Hour)
}

// specSimSeedRemediationEvent writes a cluster-scoped node-history breakfix
// event, the shape return intake's history read requires
func specSimSeedRemediationEvent(t *testing.T, env *TestEnvironment, hostname string, eventType string, at time.Time) {
	t.Helper()
	if _, err := env.Pool.Exec(specSimTenantContext(t), `
		INSERT INTO node_history (tenant_uuid, hostname, workflow_id, event_type, occurred_at, cluster_id)
		VALUES ($1, $2, 'wf-return-intake', $3, $4, $5)`,
		tenant.DefaultTenantUUID, hostname, eventType, at.UTC(), specSimClusterID); err != nil {
		t.Fatalf("seed remediation event %s for %s: %v", eventType, hostname, err)
	}
}

// awaitSpecSimVerdicts waits until each node's latest evidence for the test
// reads want and no screen-test lock remains, because launches dispatch real
// async runs and the next tick must observe their settled world
func awaitSpecSimVerdicts(t *testing.T, env *TestEnvironment, test specSimTest, hostnames []string, want screentesthistory.EventType) {
	t.Helper()
	awaitSpecSimVerdictsForScope(t, env, pipeline.TouchlessPipelineScope(), []string{screentest.E2ETouchlessPipelineTag}, test, hostnames, want)
}

// awaitSpecSimVerdictsForScope is awaitSpecSimVerdicts for a family that runs
// under another scope and so selects its runs by that scope's tags
func awaitSpecSimVerdictsForScope(t *testing.T, env *TestEnvironment, scope pipeline.PipelineScope, tags []string, test specSimTest, hostnames []string, want screentesthistory.EventType) {
	t.Helper()
	ctx := specSimTenantContext(t)
	entrypoint := testnames.NormalizeTestWorkflowName(test.workflow)
	deadline := time.Now().Add(2 * time.Minute)
	for {
		settled := true
		statuses, err := screentesthistory.GetScreenTestStatusesByDatacenterNodeIDs(ctx, env.Pool, test.script, entrypoint,
			hostnames, tags, 0, true, scope.ScriptName, scope.EntrypointName, nil, "")
		if err != nil {
			t.Fatalf("read %s statuses: %v", test.workflow, err)
		}
		for _, hostname := range hostnames {
			status := statuses[hostname]
			if status == nil || status.EventType != want {
				settled = false
				break
			}
		}
		if settled {
			var locked int
			if err := env.Pool.QueryRow(ctx,
				"SELECT COUNT(*) FROM screentest_node_locks WHERE tenant_uuid = $1 AND hostname = ANY($2)",
				tenant.DefaultTenantUUID, hostnames).Scan(&locked); err != nil {
				t.Fatalf("read node locks: %v", err)
			}
			if locked == 0 {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s to settle as %s on %v", test.workflow, want, hostnames)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func requireSpecSimLastTransition(t *testing.T, env *TestEnvironment, node string, transitionType pipeline.NodeTransitionType, phase pipeline.PhaseType) pipeline.NodeLastTransition {
	t.Helper()
	return requireSpecSimLastTransitionForScope(t, env, pipeline.TouchlessPipelineScope(), node, transitionType, phase)
}

func requireSpecSimLastTransitionForScope(t *testing.T, env *TestEnvironment, scope pipeline.PipelineScope, node string, transitionType pipeline.NodeTransitionType, phase pipeline.PhaseType) pipeline.NodeLastTransition {
	t.Helper()
	transition, ok := specSimLastTransitionsForScope(t, env, scope, []string{node})[node]
	if !ok {
		t.Fatalf("node %s has no recorded pipeline state", node)
	}
	if transition.TransitionType != transitionType || transition.CurrentPhase != phase {
		t.Fatalf("node %s recorded %s at phase %s, want %s at %s",
			node, transition.TransitionType, transition.CurrentPhase, transitionType, phase)
	}
	return transition
}

// specSimTransitionRecord is one recorded transition row's asserted fields;
// nullable columns read as ""
type specSimTransitionRecord struct {
	ReasonCode    pipeline.ReasonCodeType
	Reason        string
	ToReservation string
	DomainName    string
}

// specSimTransitionRecords returns every recorded row for one node's
// (transition, phase), oldest first; len is the exactly-once count
func specSimTransitionRecords(t *testing.T, env *TestEnvironment, node string,
	transition pipeline.NodeTransitionType, phase pipeline.PhaseType,
) []specSimTransitionRecord {
	t.Helper()
	return specSimTransitionRecordsForScope(t, env, pipeline.TouchlessPipelineScope(), node, transition, phase)
}

func specSimTransitionRecordsForScope(t *testing.T, env *TestEnvironment, scope pipeline.PipelineScope, node string,
	transition pipeline.NodeTransitionType, phase pipeline.PhaseType,
) []specSimTransitionRecord {
	t.Helper()
	rows, err := env.Pool.Query(specSimTenantContext(t), `
		SELECT reason_code, COALESCE(reason, ''), COALESCE(to_reservation, ''), COALESCE(domain_name, '')
		FROM screentest_pipeline_node_transitions
		WHERE tenant_uuid = $1 AND script_name = $2 AND entrypoint_name = $3
		  AND datacenter_node_id = $4 AND transition_type = $5 AND phase = $6
		ORDER BY id`,
		tenant.DefaultTenantUUID, scope.ScriptName, scope.EntrypointName, node, string(transition), string(phase))
	if err != nil {
		t.Fatalf("read transition rows for %s: %v", node, err)
	}
	defer rows.Close()
	records := make([]specSimTransitionRecord, 0)
	for rows.Next() {
		var record specSimTransitionRecord
		var code string
		if err := rows.Scan(&code, &record.Reason, &record.ToReservation, &record.DomainName); err != nil {
			t.Fatalf("scan transition row for %s: %v", node, err)
		}
		record.ReasonCode = pipeline.ReasonCodeType(code)
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read transition rows for %s: %v", node, err)
	}
	return records
}

// specSimTransitionReasons returns every recorded reason for one node's
// (transition, phase) rows, oldest first; len is the exactly-once count
func specSimTransitionReasons(t *testing.T, env *TestEnvironment, node string,
	transition pipeline.NodeTransitionType, phase pipeline.PhaseType,
) []string {
	t.Helper()
	records := specSimTransitionRecords(t, env, node, transition, phase)
	reasons := make([]string, 0, len(records))
	for _, record := range records {
		reasons = append(reasons, record.Reason)
	}
	return reasons
}

func specSimTransitionCount(t *testing.T, env *TestEnvironment, node string,
	transition pipeline.NodeTransitionType, phase pipeline.PhaseType,
) int {
	t.Helper()
	return len(specSimTransitionRecords(t, env, node, transition, phase))
}

func specSimTransitionCountForScope(t *testing.T, env *TestEnvironment, scope pipeline.PipelineScope, node string,
	transition pipeline.NodeTransitionType, phase pipeline.PhaseType,
) int {
	t.Helper()
	return len(specSimTransitionRecordsForScope(t, env, scope, node, transition, phase))
}

// requireSpecSimTransitionOnce asserts exactly one (transition, phase) row
// for the node carrying the reason code, with every needle in its reason
func requireSpecSimTransitionOnce(t *testing.T, env *TestEnvironment, node string, transition pipeline.NodeTransitionType,
	phase pipeline.PhaseType, code pipeline.ReasonCodeType, needles ...string,
) specSimTransitionRecord {
	t.Helper()
	records := specSimTransitionRecords(t, env, node, transition, phase)
	if len(records) != 1 {
		t.Fatalf("node %s: %s rows at %s = %d (%+v), want exactly 1", node, transition, phase, len(records), records)
	}
	record := records[0]
	if record.ReasonCode != code {
		t.Errorf("node %s: %s at %s reason_code = %s, want %s (reason %q)", node, transition, phase, record.ReasonCode, code, record.Reason)
	}
	for _, needle := range needles {
		if !strings.Contains(record.Reason, needle) {
			t.Errorf("node %s: %s at %s reason %q does not contain %q", node, transition, phase, record.Reason, needle)
		}
	}
	return record
}

// expectSpecSimSkippedOnce pins the exactly-once hold record: one
// PHASE_SKIPPED row at the phase whose reason names every needle
func expectSpecSimSkippedOnce(t *testing.T, env *TestEnvironment, node string, phase pipeline.PhaseType, needles ...string) {
	t.Helper()
	records := specSimTransitionRecords(t, env, node, pipeline.NodeTransitionPhaseSkipped, phase)
	if len(records) != 1 {
		t.Errorf("node %s: PHASE_SKIPPED rows at %s = %d (%+v), want exactly 1", node, phase, len(records), records)
		return
	}
	for _, needle := range needles {
		if !strings.Contains(records[0].Reason, needle) {
			t.Errorf("node %s: PHASE_SKIPPED reason %q does not contain %q", node, records[0].Reason, needle)
		}
	}
}

func specSimAllTransitionCount(t *testing.T, env *TestEnvironment, node string) int {
	t.Helper()
	scope := pipeline.TouchlessPipelineScope()
	var count int
	if err := env.Pool.QueryRow(specSimTenantContext(t), `
		SELECT COUNT(*)
		FROM screentest_pipeline_node_transitions
		WHERE tenant_uuid = $1 AND script_name = $2 AND entrypoint_name = $3 AND datacenter_node_id = $4`,
		tenant.DefaultTenantUUID, scope.ScriptName, scope.EntrypointName, node).Scan(&count); err != nil {
		t.Fatalf("count transition rows for %s: %v", node, err)
	}
	return count
}

// specSimNodeState reads the node_state projection directly, distinct from
// specSimLastTransitions which reads the transitions log
func specSimNodeState(t *testing.T, env *TestEnvironment, node string) pipeline.NodeState {
	t.Helper()
	state, err := pipeline.GetNodeState(specSimTenantContext(t), env.Pool, node, pipeline.TouchlessPipelineScope())
	if err != nil {
		t.Fatalf("read node state for %s: %v", node, err)
	}
	if state == nil {
		t.Fatalf("node %s has no node_state projection", node)
	}
	return *state
}

// requireSpecSimExcludedProjection pins an excluded member parked at the phase
// it owes: SKIPPED, with next_step that same phase
func requireSpecSimExcludedProjection(t *testing.T, env *TestEnvironment, node string, phase pipeline.PhaseType) {
	t.Helper()
	state := specSimNodeState(t, env, node)
	if state.CurrentPhase != phase || state.CurrentPhaseStatus != pipeline.PhaseStatusSkipped || state.NextStep != phase {
		t.Errorf("excluded node %s node_state = {phase=%s status=%s next=%s}, want %s/SKIPPED/%s",
			node, state.CurrentPhase, state.CurrentPhaseStatus, state.NextStep, phase, phase)
	}
}

// specSimDispatch identifies one live run and the nodes and tags it launched with.
type specSimDispatch struct {
	WorkflowID string
	RunID      string
	Nodes      []string
	Tags       []string
}

// specSimNewDispatches returns every live dispatch of the test not yet in
// seen, oldest first, and marks them seen, so one call per tick reads that
// tick's dispatches. Seeded evidence rows are excluded by their run id prefix
func specSimNewDispatches(t *testing.T, env *TestEnvironment, test specSimTest, seedRunPrefix string, seen map[string]bool) []specSimDispatch {
	t.Helper()
	rows, err := env.Pool.Query(specSimTenantContext(t), `
		SELECT r.workflow_id, r.run_id, r.node_selection,
		       COALESCE(array_agg(tag.value ORDER BY tag.value) FILTER (WHERE tag.value IS NOT NULL), '{}')
		FROM screentest_runs r
		LEFT JOIN screentest_run_tag link ON link.tenant_uuid = r.tenant_uuid AND link.run_id = r.run_id
		LEFT JOIN screentest_tags tag ON tag.tenant_uuid = link.tenant_uuid AND tag.id = link.tag_id
		WHERE r.tenant_uuid = $1 AND r.entrypoint_name = $2 AND r.run_id NOT LIKE $3
		GROUP BY r.workflow_id, r.run_id, r.node_selection, r.created_at
		ORDER BY r.created_at, r.run_id`,
		tenant.DefaultTenantUUID, testnames.NormalizeTestWorkflowName(test.workflow), seedRunPrefix+"%")
	if err != nil {
		t.Fatalf("read %s dispatches: %v", test.workflow, err)
	}
	defer rows.Close()
	dispatches := make([]specSimDispatch, 0)
	for rows.Next() {
		var dispatch specSimDispatch
		var raw []byte
		if err := rows.Scan(&dispatch.WorkflowID, &dispatch.RunID, &raw, &dispatch.Tags); err != nil {
			t.Fatalf("scan %s dispatch: %v", test.workflow, err)
		}
		if seen[dispatch.RunID] {
			continue
		}
		seen[dispatch.RunID] = true
		var selection struct {
			ExplicitNodes []string `json:"explicit_nodes"`
		}
		if err := json.Unmarshal(raw, &selection); err != nil {
			t.Fatalf("decode %s dispatch node selection: %v", test.workflow, err)
		}
		dispatch.Nodes = selection.ExplicitNodes
		slices.Sort(dispatch.Nodes)
		dispatches = append(dispatches, dispatch)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read %s dispatches: %v", test.workflow, err)
	}
	return dispatches
}

func specSimDispatchSets(dispatches []specSimDispatch) [][]string {
	sets := make([][]string, 0, len(dispatches))
	for _, dispatch := range dispatches {
		sets = append(sets, dispatch.Nodes)
	}
	return sets
}

// specSimNotificationWebhook is a private Slack-webhook stand-in per test
// environment, so a post count is never raced by parallel scenarios; the
// counter tells a real post apart from a deduped or clear-only send
func specSimNotificationWebhook(t *testing.T) (string, *atomic.Int64) {
	t.Helper()
	posts := &atomic.Int64{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		posts.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, posts
}

// specSimNotificationSend is one payload the notifier handed the module seam;
// Posted is true only when the send reached the webhook
type specSimNotificationSend struct {
	Key        string
	Phase      string
	Condition  string
	Hostnames  []string
	Reason     string
	DomainName string
	Posted     bool
}

// specSimNotificationRecorder captures every pipeline-notification send, then
// delegates to the real module
type specSimNotificationRecorder struct {
	specSimLaunchGate
	mu    sync.Mutex
	sends []specSimNotificationSend
	// wired by setupSpecSimEnv to the environment's webhook counter
	webhookPosts *atomic.Int64
}

//workflowcheck:ignore records into shared test state in place of a real sender; tests never replay
func (r *specSimNotificationRecorder) SendPipelineNotification(ctx workflow.Context, channel string, scope pipeline.PipelineScope, pipelineRunID int64,
	phase, condition string, hostnames []string, status, reason, action, notificationKey, group, domainName string,
) error {
	var before int64
	if r.webhookPosts != nil {
		before = r.webhookPosts.Load()
	}
	err := r.specSimLaunchGate.SendPipelineNotification(ctx, channel, scope, pipelineRunID,
		phase, condition, hostnames, status, reason, action, notificationKey, group, domainName)
	if !workflow.IsReplaying(ctx) {
		posted := r.webhookPosts != nil && r.webhookPosts.Load() > before
		r.mu.Lock()
		r.sends = append(r.sends, specSimNotificationSend{
			Key: notificationKey, Phase: phase, Condition: condition,
			Hostnames: append([]string(nil), hostnames...), Reason: reason, DomainName: domainName,
			Posted: posted,
		})
		r.mu.Unlock()
	}
	return err
}

// SendPipelineNotifications is the engine's tick-wide send; the recorder
// hands the module one notification at a time through that same batch path,
// because the webhook counter can only attribute a post to a single payload
//
//workflowcheck:ignore records into shared test state in place of a real sender; tests never replay
func (r *specSimNotificationRecorder) SendPipelineNotifications(ctx workflow.Context, channel string, scope pipeline.PipelineScope, pipelineRunID int64,
	notifications []pipeline.PipelineNotification,
) error {
	var firstErr error
	for _, notification := range notifications {
		var before int64
		if r.webhookPosts != nil {
			before = r.webhookPosts.Load()
		}
		err := r.specSimLaunchGate.SendPipelineNotifications(ctx, channel, scope, pipelineRunID, []pipeline.PipelineNotification{notification})
		if !workflow.IsReplaying(ctx) {
			posted := r.webhookPosts != nil && r.webhookPosts.Load() > before
			r.mu.Lock()
			r.sends = append(r.sends, specSimNotificationSend{
				Key: notification.NotificationKey, Phase: notification.Phase, Condition: notification.Condition,
				Hostnames: append([]string(nil), notification.Hostnames...), Reason: notification.Reason, DomainName: notification.DomainName,
				Posted: posted,
			})
			r.mu.Unlock()
		}
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// raisesWithPrefix returns the posted raise payloads whose key starts with the
// prefix, for whole-journey no-bell assertions
func (r *specSimNotificationRecorder) raisesWithPrefix(prefix string) []specSimNotificationSend {
	r.mu.Lock()
	defer r.mu.Unlock()
	matched := make([]specSimNotificationSend, 0)
	for _, send := range r.sends {
		if strings.HasPrefix(send.Key, prefix) && len(send.Hostnames) > 0 && send.Posted {
			matched = append(matched, send)
		}
	}
	return matched
}

func (r *specSimNotificationRecorder) raisesFor(key string) []specSimNotificationSend {
	r.mu.Lock()
	defer r.mu.Unlock()
	matched := make([]specSimNotificationSend, 0)
	for _, send := range r.sends {
		if send.Key == key && len(send.Hostnames) > 0 && send.Posted {
			matched = append(matched, send)
		}
	}
	return matched
}

// specSimNotificationState reads the module's durable dedup row for one key
func specSimNotificationState(t *testing.T, env *TestEnvironment, key string) (cleared bool, hostnames []string) {
	t.Helper()
	err := env.Pool.QueryRow(specSimTenantContext(t), `
		SELECT cleared_at IS NOT NULL, node_hostnames
		FROM screentest_pipeline_notification_state
		WHERE tenant_uuid = $1 AND notification_key = $2`,
		tenant.DefaultTenantUUID, key).Scan(&cleared, &hostnames)
	if err != nil {
		t.Fatalf("read notification state for %s: %v", key, err)
	}
	return cleared, hostnames
}

// the standing half is what a no-repost check cannot see, since a standing key
// never posts again
func requireSpecSimNotificationStanding(t *testing.T, env *TestEnvironment, key string, hostnames []string) {
	t.Helper()
	if cleared, got := specSimNotificationState(t, env, key); cleared || !slices.Equal(got, hostnames) {
		t.Errorf("notification %s: cleared=%v hostnames=%v, want standing naming %v", key, cleared, got, hostnames)
	}
}

// --- rack-grouped harness ---
//
// Shared by the rack-grouped scenario families: they tick the same kind of
// spec under the spec pipeline scope, the only one whose phase list carries
// the rack phase, so the identity and the seeding helpers live here.

const specRackEngineScript = "e2e_spec_pipeline_rack_engine.star"

// phaseRCKST is the rack phase every rack-grouped spec names
const phaseRCKST = pipeline.PhaseFastInRack

// specRackScope is the identity a rack-grouped spec's ticks run under
var specRackScope = pipeline.TouchlessPipelineSpecScope()

// specRackSuiteStarlark registers always-passing SNST/RCKST/MNST validators;
// every scenario's evidence is seeded, never produced by a validator, so a
// launched run's outcome is never in question
const specRackSuiteStarlark = `
def snst_phase(node_group):
    """
    Validate a group of nodes for the SNST phase.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "",
        "known_bad_nodes": {},
    }

def rckst_phase(node_group):
    """
    Validate a group of nodes for the RCKST phase.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "",
        "known_bad_nodes": {},
    }

def mnst_phase(node_group):
    """
    Validate a group of nodes for the MNST phase.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "",
        "known_bad_nodes": {},
    }

screentest.validator(register_workflow(snst_phase))
screentest.validator(register_workflow(rckst_phase))
screentest.validator(register_workflow(mnst_phase))
`

// specRackRCKST is the rack phase's validator; SNST and MNST reuse specSimSNST
// and specSimMNST, which name the same script and workflow the suite stubs register
var specRackRCKST = specSimTest{script: specSimNodeSuiteScript, workflow: "rckst_phase"}

// specSeededRun is the handle a seeded run leaves behind, so a scenario can
// settle the same evidence later (a mid-run wait scenario)
type specSeededRun struct {
	runID            string
	orchestrationIDs []int64
}

// specSeedRunPrefix marks seeded runs apart from the engine's own dispatches;
// the dispatch readers exclude by it, so seeds never read as launches
const specSeedRunPrefix = "spec-seed-"

// specSeedSeq mints process-unique ids for seeded runs: the status
// read's tag subquery matches orchestration ids globally, so two tests' seeds
// must never share one
var specSeedSeq atomic.Int64

// seedSpecEvidence writes real screentest evidence the way the engine
// reads it back: one tagged run row and one history row per (node, attempt),
// each attempt its own orchestration, so the compact status read derives
// (latest event, run count) from actual store rows. tag is the launch tag of
// the scope the family runs under: screentest.E2ETouchlessPipelineTag for the
// default pipeline scope, pipeline.E2ETouchlessSpecPipelineTag for the spec
// scope, since the status read only counts runs carrying the scope's tag.
// group is whatever the target phase's grouping unit resolves to for these
// hostnames (a hostname for a node-unit phase, a rack name for RCKST, a
// domain name for MNST).
func seedSpecEvidence(t *testing.T, env *TestEnvironment, tag string, test specSimTest, hostnames []string, group string,
	event screentesthistory.EventType, occurredAt time.Time, runs int,
) specSeededRun {
	t.Helper()
	if runs < 1 {
		t.Fatalf("seedSpecEvidence: runs must be at least 1, got %d", runs)
	}
	ctx := specSimTenantContext(t)
	seeded := specSeededRun{runID: fmt.Sprintf(specSeedRunPrefix+"%s-%s-%d", test.workflow, group, specSeedSeq.Add(1))}
	runID := seeded.runID
	entrypoint := testnames.NormalizeTestWorkflowName(test.workflow)
	if err := screentest.Insert(ctx, env.Pool, &screentest.ScreenTestRun{
		WorkflowID:     runID,
		RunID:          runID,
		ScriptName:     test.script,
		EntrypointName: entrypoint,
		NodeSelection:  &screentest.NodeSelectionConfig{ExplicitNodes: slices.Clone(hostnames)},
		Tags:           []string{tag},
		CreatedAt:      occurredAt,
		UpdatedAt:      occurredAt,
	}); err != nil {
		t.Fatalf("seed screentest run %s: %v", runID, err)
	}
	phaseNumber := 1
	for attempt := 0; attempt < runs; attempt++ {
		orchestrationID := specSeedSeq.Add(1)
		seeded.orchestrationIDs = append(seeded.orchestrationIDs, orchestrationID)
		at := occurredAt.Add(time.Duration(attempt) * time.Minute)
		for _, hostname := range hostnames {
			host := hostname
			nodeID := hostname
			groupCopy := group
			if err := screentesthistory.Insert(ctx, env.Pool, &screentesthistory.ScreenTestHistory{
				OccurredAt:       at,
				OrchestrationID:  orchestrationID,
				PhaseNumber:      &phaseNumber,
				GroupID:          &groupCopy,
				Hostname:         &host,
				DatacenterNodeID: &nodeID,
				TestKind:         entrypoint,
				EventType:        event,
				WorkflowID:       runID,
				RunID:            runID,
			}); err != nil {
				t.Fatalf("seed history row for %s: %v", hostname, err)
			}
		}
	}
	return seeded
}

// seedSpecPassedThrough seeds a settled pass for each given test, every
// attempt under the one group, so a node reads as having cleared every phase
// up to the one a scenario wants owed next
func seedSpecPassedThrough(t *testing.T, env *TestEnvironment, hostnames []string, group string, at time.Time, tests ...specSimTest) {
	t.Helper()
	for _, test := range tests {
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, test, hostnames, group, screentesthistory.EventTypePassed, at, 1)
	}
}

// seedSpecRackSNSTPass seeds every node's SNST pass individually: SNST's
// grouping unit is node, so each row's group is the node's own hostname, not
// a shared label
func seedSpecRackSNSTPass(t *testing.T, env *TestEnvironment, hostnames []string, occurredAt time.Time) {
	t.Helper()
	for _, hostname := range hostnames {
		seedSpecEvidence(t, env, pipeline.E2ETouchlessSpecPipelineTag, specSimSNST, []string{hostname}, hostname, screentesthistory.EventTypePassed, occurredAt, 1)
	}
}
