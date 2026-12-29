// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Pins who reads a member's raw facts: the classifier and the reads that
// build them, plus the readers that need a fact no state carries
package touchless

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"slices"
	"sort"
	"testing"
)

// rawFactReaders names every function allowed to read a memberFacts field,
// with the fact it needs. Anything else reads the member's verdict
var rawFactReaders = map[string]string{
	// the reads that build the facts, and the classifier that judges them
	"locateSeeds": "builder", "stampGroups": "builder", "readLive": "builder",
	"readEvidenceHere": "builder", "markPeerPassedOn": "builder", "absent": "builder", "index": "builder",
	"classifyMember": "classifier", "workFor": "classifier", "judgeWork": "classifier",
	"placeOf": "classifier", "repairPlace": "classifier", "liveVerdict": "classifier",
	"dueVerdict": "classifier", "ourWorkInFlight": "classifier", "passedOn": "classifier",
	"beganAfter": "classifier", "vanished": "classifier",
	"locate": "classifier", "routeTook": "classifier", "openEntryRepair": "classifier",
	// facts no state carries
	"absentReason":              "where the member sits, for hold prose",
	"selectReady":               "the owed phase's evidence, for hold prose",
	"planParticipantAccounting": "the group label it files the member under",
	"planOverdue":               "group label and the repair window an overdue notice names",
	"unlabeled":                 "the hostname a refusal names",
	"memberVerdicts":            "whether settlement reached a member outside the role",
	"planStrayActions":          "location, live reason, lock and failure snapshot its records carry",
	"strayReview":               "whether the stray has a group, and where it sits",
	"strayPassDeferred":         "the stray's group label",
	"where":                     "where the member sits, for a reason's prose",
}

type noImports struct{}

func (noImports) Import(string) (*types.Package, error) {
	return nil, errors.New("imports are not needed to resolve memberFacts fields")
}

func TestRawMemberFactsHaveNamedReaders(t *testing.T) {
	requireNamedReaders(t, fieldReaders(t, "memberFacts", ""), rawFactReaders,
		"reads a member's raw facts; read its verdict, or name the fact it needs in rawFactReaders")
}

// launchabilityReaders names every function allowed to read a node's live
// launchability: it decides only whether a present member counts toward its
// cohort, and every group effect comes from the member's state
var launchabilityReaders = map[string]string{
	"tallyGroup":      "whether a present member counts toward the cohort",
	"hostnamesWith":   "the unlaunchable-pass pick, the complement of the cohort the gate counted",
	"graduationWaits": "whether a settled pass may move now, which no state carries",
	// the reads that turn launchability into what the rest consume, before
	// any member has a state
	"applyLiveOverlay":    "the BCM and lock overlay that produces the launchability the rest read",
	"planDiscoveryCohort": "the classifier contract's checks and which nodes join a group",
	"liveVerdict":         "the member ladder's live rung, which turns launchability into a state",
	// the operator print shows launchability; it decides nothing
	"phaseLines": "the cohort's counts in a phase's print",
	"heldLine":   "a held group's launchable count and each blocker's state in its print",
}

func TestLaunchabilityHasNamedReaders(t *testing.T) {
	requireNamedReaders(t, fieldReaders(t, "NodeClassification", "Launchability"), launchabilityReaders,
		"reads a node's launchability; only cohort counting may, or name it in launchabilityReaders")
}

// fieldReaders names every production function selecting a field of the
// named struct type; an empty field matches every field
func fieldReaders(t *testing.T, typeName, field string) map[string]bool {
	t.Helper()
	fset := token.NewFileSet()
	files := make([]*ast.File, 0)
	for name, source := range productionSources(t) {
		parsed, err := parser.ParseFile(fset, name, source, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		files = append(files, parsed)
	}
	info := &types.Info{Selections: map[*ast.SelectorExpr]*types.Selection{}}
	conf := types.Config{Importer: noImports{}, Error: func(error) {}}
	_, _ = conf.Check("touchless", fset, files, info)
	readers := map[string]bool{}
	for _, file := range files {
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				selector, ok := node.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				selection, found := info.Selections[selector]
				if !found || selection.Kind() != types.FieldVal || (field != "" && selection.Obj().Name() != field) {
					return true
				}
				recv := selection.Recv()
				if pointer, isPointer := recv.(*types.Pointer); isPointer {
					recv = pointer.Elem()
				}
				if named, isNamed := recv.(*types.Named); isNamed && named.Obj().Name() == typeName {
					readers[fn.Name.Name] = true
				}
				return true
			})
		}
	}
	return readers
}

// requireNamedReaders fails on a reader the allowlist does not name, and on
// an allowlisted name that no longer reads
func requireNamedReaders(t *testing.T, readers map[string]bool, allowed map[string]string, refusal string) {
	t.Helper()
	got := make([]string, 0, len(readers))
	for name := range readers {
		got = append(got, name)
	}
	sort.Strings(got)
	for _, name := range got {
		if _, ok := allowed[name]; !ok {
			t.Errorf("%s %s", name, refusal)
		}
	}
	for name := range allowed {
		if !slices.Contains(got, name) {
			t.Errorf("the allowlist names %s, which no longer reads the field; drop it", name)
		}
	}
}
