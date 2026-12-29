// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// runLiveEntry runs entry as the live pipeline's registered workflow
func runLiveEntry(t *testing.T, cluster *fakeCluster, entry string) error {
	t.Helper()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", New(cluster.deps()))))
	live := pipeline.TouchlessPipelineScope()
	return runScriptEntrypoint(rt, scopeScript, entry, func(ctx workflow.Context) workflow.Context {
		return runningWorkflowCtx(ctx, live.ScriptName, live.EntrypointName)
	})
}

// a live tick records its pipeline and spec before any other effect, from
// either primitive that opens a tick
func TestLiveTickRegistersItsPipelineFirst(t *testing.T) {
	t.Parallel()
	for _, entry := range []string{"tick_one", "run_live"} {
		entry := entry
		t.Run(entry, func(t *testing.T) {
			t.Parallel()
			cluster := newFakeCluster().withRole("screening", "n1", "n2")
			if err := runLiveEntry(t, cluster, entry); err != nil {
				t.Fatal(err)
			}
			if len(cluster.calls) == 0 || cluster.calls[0] != "register_pipeline" {
				t.Fatalf("calls = %v, want register_pipeline first", cluster.calls)
			}
			if len(cluster.registered) != 1 {
				t.Fatalf("registered = %+v, want one registration", cluster.registered)
			}
			got := cluster.registered[0]
			// the registered name is the tag the tick's runs carry
			if got.Scope != pipeline.TouchlessPipelineScope() || got.ScriptID != testScriptID || got.Name != pipeline.E2ETouchlessPipelineTag {
				t.Errorf("registered %s/%s script %s name %q, want the live workflow, the running script version, and the spec's name %q",
					got.Scope.ScriptName, got.Scope.EntrypointName, got.ScriptID, got.Name, pipeline.E2ETouchlessPipelineTag)
			}
			var raw map[string]any
			if err := json.Unmarshal(got.Spec, &raw); err != nil || raw["name"] != pipeline.E2ETouchlessPipelineTag {
				t.Fatalf("spec = %s (%v), want the raw spec dict", got.Spec, err)
			}
		})
	}
}

// a dry tick records nothing, so it writes no registry row of its own
func TestDryTickRegistersNothing(t *testing.T) {
	t.Parallel()
	for _, entry := range []string{"open_tick", "run_dry"} {
		entry := entry
		t.Run(entry, func(t *testing.T) {
			t.Parallel()
			cluster := newFakeCluster().withRole("screening", "n1", "n2")
			if err := runLiveEntry(t, cluster, entry); err != nil {
				t.Fatal(err)
			}
			if len(cluster.registered) != 0 || slices.Contains(cluster.calls, "register_pipeline") || len(cluster.runScopes) != 0 {
				t.Errorf("registered %+v, runs minted %v; want neither from a dry tick", cluster.registered, cluster.runScopes)
			}
		})
	}
}

// a refused registration, a taken name or a database fault alike, stops
// the tick before any other effect
func TestRegistrationFailureFailsTheTick(t *testing.T) {
	t.Parallel()
	for _, entry := range []string{"tick_one", "run_live"} {
		entry := entry
		t.Run(entry, func(t *testing.T) {
			t.Parallel()
			cluster := newFakeCluster().withRole("screening", "n1", "n2")
			cluster.registerErr = errors.New(`pipeline name "e2e_touchless_pipeline" is already registered by other.star/run; rename one`)
			err := runLiveEntry(t, cluster, entry)
			if err == nil || !strings.Contains(err.Error(), "already registered by other.star/run") {
				t.Fatalf("error = %v, want the registration failure", err)
			}
			if !slices.Equal(cluster.calls, []string{"register_pipeline"}) {
				t.Errorf("calls = %v, want nothing after the failed registration", cluster.calls)
			}
		})
	}
}

// the name is the tag every run carries, so a name longer than a run tag
// fails at load
func TestSpecNameLengthCap(t *testing.T) {
	t.Parallel()
	for length, wantErr := range map[int]bool{128: false, 129: true} {
		length, wantErr := length, wantErr
		t.Run(strconv.Itoa(length), func(t *testing.T) {
			t.Parallel()
			dict := engineRootDict()
			dict["name"] = strings.Repeat("a", length)
			_, err := New(Deps{}).resolveSpec(dict)
			if refused := err != nil && strings.Contains(err.Error(), "at most 128"); refused != wantErr || (err != nil && !refused) {
				t.Fatalf("resolveSpec(%d-char name) error = %v, want error %v", length, err, wantErr)
			}
		})
	}
}

// a removed key is a typo now, like any other unknown root key
func TestSpecRefusesRunSelectionTag(t *testing.T) {
	t.Parallel()
	dict := engineRootDict()
	dict["run_selection_tag"] = "e2e_touchless_pipeline"
	if _, err := New(Deps{}).resolveSpec(dict); err == nil || !strings.Contains(err.Error(), "run_selection_tag") {
		t.Fatalf("resolveSpec error = %v, want run_selection_tag refused", err)
	}
}

// the encoding is the dict as the script wrote it: two dicts differing in
// one knob are two specs, and key order never matters
func TestSpecEncodingIsTheRawDict(t *testing.T) {
	t.Parallel()
	module := New(Deps{})
	first, err := module.resolveSpec(engineRootDict())
	if err != nil {
		t.Fatal(err)
	}
	again, err := module.resolveSpec(engineRootDict())
	if err != nil {
		t.Fatal(err)
	}
	knobbed := engineRootDict()
	knobbed["phases"].([]any)[0].(map[string]any)["max_test_runs"] = 3
	changed, err := module.resolveSpec(knobbed)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first.encoded, again.encoded) || bytes.Equal(first.encoded, changed.encoded) {
		t.Fatalf("encodings = %s, %s, %s; want equal dicts equal and a changed knob different", first.encoded, again.encoded, changed.encoded)
	}
}

// Registry reads must agree with the phases and validators a tick actually runs.
func TestDecodeSpecPhasesAgreesWithTheParser(t *testing.T) {
	t.Parallel()
	// grouping "" leaves the key out, and next "" makes the phase terminal
	phase := func(name, grouping, launch, next string, minNodes int) map[string]any {
		out := map[string]any{
			"name": name, "role": "screening", "suite": strings.ToLower(strings.TrimSpace(name)),
			"launch": map[string]any{"unit": launch}, "min_nodes": minNodes, "max_test_runs": 1,
			"on_pass": map[string]any{"to_role": "screening"},
		}
		if grouping != "" {
			out["grouping"] = map[string]any{"unit": grouping}
		}
		if next != "" {
			out["on_pass"] = map[string]any{"to": next, "via": "history"}
		}
		return out
	}
	spec := func(phases ...map[string]any) map[string]any {
		suites := map[string]any{}
		raw := make([]any, 0, len(phases))
		for _, p := range phases {
			suite := p["suite"].(string)
			suites[suite] = map[string]any{"script_name": "st", "workflow_name": suite}
			raw = append(raw, p)
		}
		return map[string]any{
			"name": pipeline.E2ETouchlessPipelineTag,
			"bindings": map[string]any{
				"role_bindings":        map[string]any{"screening": "r-screening"},
				"notification_channel": "#pipeline-alerts",
			},
			"suites": suites,
			"phases": raw,
		}
	}
	// each phase's one suite is its lowercased name, run as that workflow
	kind := func(suite string) string { return "screen_test_" + suite }
	// a dispatch suite keyed apart from its phase: its runs record the
	// phase's name, not the suite's
	dispatchSpec := spec(phase("SNST", "", "domain", "", 2))
	dispatchSpec["suites"] = map[string]any{" burn ": map[string]any{"script_name": "st", "workflow_name": "dispatch", "invocations": []any{
		map[string]any{"test_entry_point": map[string]any{"reference": "diag:burn", "test_type": "smoke"}},
	}}}
	dispatchSpec["phases"].([]any)[0].(map[string]any)["suite"] = "burn"
	// a suite referenced in another case than its key
	otherCase := spec(phase("MNST", "", "domain", "", 2))
	otherCase["phases"].([]any)[0].(map[string]any)["suite"] = " MNST "
	cases := map[string]struct {
		raw  map[string]any
		want []pipeline.SpecPhase
	}{
		"rack-grouped": {
			raw:  spec(phase("fast_in_rack", "rack", "rack", "", 2)),
			want: []pipeline.SpecPhase{{Name: pipeline.PhaseFastInRack, ScopeLevel: pipeline.ScopeLevelRack, TestKind: kind("fast_in_rack")}},
		},
		"node-grouped": {
			raw:  spec(phase("SNST", "node", "node", "", 1)),
			want: []pipeline.SpecPhase{{Name: pipeline.PhaseSNST, ScopeLevel: pipeline.ScopeLevelDomain, TestKind: kind("snst")}},
		},
		"no grouping unit": {
			raw:  spec(phase("MNST", "", "domain", "", 2)),
			want: []pipeline.SpecPhase{{Name: pipeline.PhaseMNST, ScopeLevel: pipeline.ScopeLevelDomain, TestKind: kind("mnst")}},
		},
		"five phases": {
			raw: spec(
				phase(" snst ", "node", "node", "FAST_IN_RACK", 1),
				phase("FAST_IN_RACK", "rack", "rack", "MNST", 2),
				phase("MNST", "", "domain", "MRST", 2),
				phase("MRST", "domain", "domain", "WLST", 2),
				phase("WLST", "domain", "domain", "", 2),
			),
			want: []pipeline.SpecPhase{
				{Name: pipeline.PhaseSNST, ScopeLevel: pipeline.ScopeLevelDomain, TestKind: kind("snst")},
				{Name: pipeline.PhaseFastInRack, ScopeLevel: pipeline.ScopeLevelRack, TestKind: kind("fast_in_rack")},
				{Name: pipeline.PhaseMNST, ScopeLevel: pipeline.ScopeLevelDomain, TestKind: kind("mnst")},
				{Name: pipeline.PhaseMRST, ScopeLevel: pipeline.ScopeLevelDomain, TestKind: kind("mrst")},
				{Name: pipeline.PhaseWLST, ScopeLevel: pipeline.ScopeLevelDomain, TestKind: kind("wlst")},
			},
		},
		"suite referenced in another case": {
			raw:  otherCase,
			want: []pipeline.SpecPhase{{Name: pipeline.PhaseMNST, ScopeLevel: pipeline.ScopeLevelDomain, TestKind: kind("mnst")}},
		},
		"dispatch suite keyed apart from its phase": {
			raw:  dispatchSpec,
			want: []pipeline.SpecPhase{{Name: pipeline.PhaseSNST, ScopeLevel: pipeline.ScopeLevelDomain, TestKind: "screen_test_dispatch", Dispatch: true}},
		},
	}
	for name, tc := range cases {
		name, tc := name, tc
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			parsed, err := parseTestSpec(tc.raw)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			fromParser := make([]pipeline.SpecPhase, 0, len(parsed.Phases))
			for _, p := range parsed.Phases {
				scopeLevel := pipeline.ScopeLevelDomain
				if p.GroupingUnit == groupingUnitRack {
					scopeLevel = pipeline.ScopeLevelRack
				}
				fromParser = append(fromParser, pipeline.SpecPhase{
					Name: p.Name, ScopeLevel: scopeLevel,
					TestKind: testnames.NormalizeTestWorkflowName(p.Suite.WorkflowName), Dispatch: recordedPhaseName(p.Name, p.Suite) != "",
				})
			}
			decoded, err := pipeline.DecodeSpecPhases(parsed.encoded)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if !slices.Equal(fromParser, tc.want) {
				t.Errorf("parser %+v, want %+v", fromParser, tc.want)
			}
			for i, phase := range parsed.Phases {
				fromParser[i].Successor = phase.OnPassTo
				fromParser[i].Validator = pipeline.Validator{
					ScriptName:   phase.Suite.ScriptName,
					WorkflowName: testnames.NormalizeTestWorkflowName(phase.Suite.WorkflowName),
					PhaseName:    recordedPhaseName(phase.Name, phase.Suite),
				}
			}
			if !slices.Equal(decoded, fromParser) {
				t.Errorf("decoded %+v, parser %+v; want them equal", decoded, fromParser)
			}
		})
	}
	// a spec the parser refuses at load is refused by the store's reader too
	refused := map[string]func(map[string]any){
		"no suite":         func(raw map[string]any) { delete(raw["phases"].([]any)[0].(map[string]any), "suite") },
		"undeclared suite": func(raw map[string]any) { raw["phases"].([]any)[0].(map[string]any)["suite"] = "missing" },
		"blank workflow": func(raw map[string]any) {
			raw["suites"].(map[string]any)["mnst"].(map[string]any)["workflow_name"] = " "
		},
		"empty invocations": func(raw map[string]any) {
			raw["suites"].(map[string]any)["mnst"].(map[string]any)["invocations"] = []any{}
		},
		"phase named NONE": func(raw map[string]any) { raw["phases"].([]any)[0].(map[string]any)["name"] = "none" },
	}
	for name, mutate := range refused {
		name, mutate := name, mutate
		t.Run("refuses "+name, func(t *testing.T) {
			t.Parallel()
			raw := spec(phase("MNST", "", "domain", "", 2))
			mutate(raw)
			if _, err := parseTestSpec(raw); err == nil {
				t.Fatal("parser accepted the spec; the case no longer pins a refusal")
			}
			encoded, err := pipeline.EncodeSpec(raw)
			if err != nil {
				t.Fatal(err)
			}
			if phases, err := pipeline.DecodeSpecPhases(encoded); err == nil {
				t.Errorf("reader accepted %+v, which the parser refuses", phases)
			}
		})
	}
}

// a tick recorded after registration takes any workflow a script runs as for
// a pipeline: it registers it and mints its run
func TestLiveTickRegistersAnyRunningWorkflow(t *testing.T) {
	t.Parallel()
	running := pipeline.PipelineScope{ScriptName: "engine_smoke.star", EntrypointName: "run_live"}
	cluster := newFakeCluster().withRole("screening", "n1", "n2")
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", New(cluster.deps()))))
	err := runScriptEntrypoint(rt, scopeScript, "run_live", func(ctx workflow.Context) workflow.Context {
		return runningWorkflowCtx(ctx, running.ScriptName, running.EntrypointName)
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(cluster.registered) != 1 || cluster.registered[0].Scope != running {
		t.Fatalf("registered = %+v, want %v", cluster.registered, running)
	}
	if len(cluster.runScopes) != 1 || cluster.runScopes[0] != running {
		t.Errorf("runs minted under %v, want %v", cluster.runScopes, running)
	}
}
