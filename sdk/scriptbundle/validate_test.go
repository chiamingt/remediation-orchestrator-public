// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptbundle

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestValidate_BuildsDeterministicDependencyGraph(t *testing.T) {
	payload := validPayload(
		ScriptBundleFile{
			Path:    "scripts/workflow.star",
			Content: "load(\"library.star\", \"message\")\nresult = message\n",
		},
		ScriptBundleFile{
			Path:    "scripts/library.star",
			Content: "message = \"hello\"\n",
		},
	)

	bundle, err := Validate(context.Background(), payload)
	if err != nil {
		t.Fatalf("Validate() error = %v", err)
	}

	if got, want := bundle.DependencyOrder, []string{"library.star", "workflow.star"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("DependencyOrder = %v, want %v", got, want)
	}
	if got, want := scriptNames(bundle.Scripts), []string{"library.star", "workflow.star"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("script names = %v, want %v", got, want)
	}
	if got, want := bundle.Payload.Files[0].Path, "scripts/library.star"; got != want {
		t.Fatalf("first normalized payload path = %q, want %q", got, want)
	}
	if _, err := ParseDigest(bundle.Digest.String()); err != nil {
		t.Fatalf("bundle digest %q is invalid: %v", bundle.Digest, err)
	}
}

func TestValidate_DoesNotMutateCallerOwnedManifest(t *testing.T) {
	requiredModules := []string{"temporal", "noderegistry"}
	payload := validPayload(
		ScriptBundleFile{Path: "scripts/example.star", Content: "value = 1\n"},
	)
	payload.Manifest.Compatibility.RequiredModules = requiredModules

	bundle, err := Validate(context.Background(), payload)
	if err != nil {
		t.Fatalf("Validate() error = %v", err)
	}

	if got, want := requiredModules, []string{"temporal", "noderegistry"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("caller required modules = %v, want %v", got, want)
	}
	if got, want := bundle.Payload.Manifest.Compatibility.RequiredModules, []string{"noderegistry", "temporal"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("normalized required modules = %v, want %v", got, want)
	}
}

func TestValidate_RejectsTooManyRequiredModules(t *testing.T) {
	payload := validPayload(
		ScriptBundleFile{Path: "scripts/example.star", Content: "value = 1\n"},
	)
	for i := range maxRequiredModules + 1 {
		payload.Manifest.Compatibility.RequiredModules = append(
			payload.Manifest.Compatibility.RequiredModules,
			fmt.Sprintf("module-%03d", i),
		)
	}

	_, err := Validate(t.Context(), payload)
	if err == nil || !strings.Contains(err.Error(), "required_modules exceeds") {
		t.Fatalf("Validate() error = %v, want required module limit", err)
	}
}

func TestValidate_RejectsInvalidScriptPaths(t *testing.T) {
	tests := []struct {
		name       string
		path       string
		wantErrSub string
	}{
		{name: "absolute", path: "/scripts/example.star", wantErrSub: "must be relative"},
		{name: "parent traversal", path: "scripts/../example.star", wantErrSub: "normalized relative path"},
		{name: "current directory", path: "scripts/./example.star", wantErrSub: "normalized relative path"},
		{name: "backslash", path: `scripts\example.star`, wantErrSub: "forward slashes"},
		{name: "volume separator", path: "scripts/C:example.star", wantErrSub: "volume separator"},
		{name: "control character", path: "scripts/bad\x00name.star", wantErrSub: "control characters"},
		{name: "outside root", path: "other/example.star", wantErrSub: "outside scripts root"},
		{name: "wrong extension", path: "scripts/example.txt", wantErrSub: "must end with .star"},
		{name: "extra period", path: "scripts/example.test.star", wantErrSub: "exactly one period"},
		{name: "empty basename", path: "scripts/.star", wantErrSub: "characters before .star"},
		{name: "empty nested basename", path: "scripts/plans/.star", wantErrSub: "characters before .star"},
		{name: "period in folder", path: "scripts/v1.2/example.star", wantErrSub: "exactly one period"},
		{
			name:       "oversized path",
			path:       "scripts/" + strings.Repeat("a", maxPathBytes) + ".star",
			wantErrSub: "exceeds 1024 bytes",
		},
		{
			name:       "oversized logical name",
			path:       "scripts/" + strings.Repeat("a", maxLogicalNameBytes) + ".star",
			wantErrSub: "name exceeds 255 bytes",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := Validate(context.Background(), validPayload(ScriptBundleFile{
				Path:    test.path,
				Content: "value = 1\n",
			}))
			if err == nil || !strings.Contains(err.Error(), test.wantErrSub) {
				t.Fatalf("Validate() error = %v, want containing %q", err, test.wantErrSub)
			}
		})
	}
}

func TestValidate_RejectsBundleResourceLimits(t *testing.T) {
	t.Run("script count", func(t *testing.T) {
		files := make([]ScriptBundleFile, MaxScriptCount+1)
		for i := range files {
			files[i] = ScriptBundleFile{
				Path:    fmt.Sprintf("scripts/script%d.star", i),
				Content: "value = 1\n",
			}
		}
		_, err := Validate(context.Background(), validPayload(files...))
		if err == nil || !strings.Contains(err.Error(), "exceeds 512 scripts") {
			t.Fatalf("Validate() error = %v, want script count error", err)
		}
	})

	t.Run("per-script bytes", func(t *testing.T) {
		_, err := Validate(context.Background(), validPayload(ScriptBundleFile{
			Path:    "scripts/example.star",
			Content: strings.Repeat("a", MaxScriptBytes+1),
		}))
		if err == nil || !strings.Contains(err.Error(), "exceeds 1048576 bytes") {
			t.Fatalf("Validate() error = %v, want per-script size error", err)
		}
	})

	t.Run("total script bytes", func(t *testing.T) {
		content := strings.Repeat("a", MaxScriptBytes)
		files := make([]ScriptBundleFile, MaxBundleScriptBytes/MaxScriptBytes+1)
		for i := range files {
			files[i] = ScriptBundleFile{
				Path:    fmt.Sprintf("scripts/script%d.star", i),
				Content: content,
			}
		}
		_, err := Validate(context.Background(), validPayload(files...))
		if err == nil || !strings.Contains(err.Error(), "exceeds 16777216 bytes") {
			t.Fatalf("Validate() error = %v, want total script size error", err)
		}
	})
}

func TestValidate_RejectsInvalidContent(t *testing.T) {
	tests := []struct {
		name       string
		content    string
		wantErrSub string
	}{
		{name: "empty", content: "", wantErrSub: "content must be non-empty"},
		{name: "whitespace", content: " \n\t", wantErrSub: "content must be non-empty"},
		{name: "invalid UTF-8", content: string([]byte{0xff}), wantErrSub: "valid UTF-8"},
		{name: "invalid Starlark", content: "def broken(:\n", wantErrSub: "failed to parse starlark"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := Validate(context.Background(), validPayload(ScriptBundleFile{
				Path:    "scripts/example.star",
				Content: test.content,
			}))
			if err == nil || !strings.Contains(err.Error(), test.wantErrSub) {
				t.Fatalf("Validate() error = %v, want containing %q", err, test.wantErrSub)
			}
		})
	}
}

func TestValidate_NamesScriptsByPathFromRoot(t *testing.T) {
	bundle, err := Validate(context.Background(), validPayload(
		ScriptBundleFile{Path: "scripts/plans/network/healthcheck.star", Content: "network = 1\n"},
		ScriptBundleFile{Path: "scripts/plans/hardware/healthcheck.star", Content: "hardware = 2\n"},
		ScriptBundleFile{Path: "scripts/greet.star", Content: "load(\"plans/network/healthcheck.star\", \"network\")\nresult = network\n"},
	))
	if err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
	if got, want := scriptNames(bundle.Scripts), []string{"greet.star", "plans/hardware/healthcheck.star", "plans/network/healthcheck.star"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("script names = %v, want %v", got, want)
	}
	if got, want := bundle.Scripts[0].Dependencies, []string{"plans/network/healthcheck.star"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("greet.star dependencies = %v, want %v", got, want)
	}
}

func TestValidate_RejectsDuplicatePaths(t *testing.T) {
	_, err := Validate(context.Background(), validPayload(
		ScriptBundleFile{Path: "scripts/shared.star", Content: "a = 1\n"},
		ScriptBundleFile{Path: "scripts/shared.star", Content: "b = 2\n"},
	))
	if err == nil || !strings.Contains(err.Error(), `duplicate script path "scripts/shared.star"`) {
		t.Fatalf("Validate() error = %v, want duplicate path error", err)
	}
}

func TestValidate_RequiresCompleteLoadClosure(t *testing.T) {
	_, err := Validate(context.Background(), validPayload(
		ScriptBundleFile{
			Path:    "scripts/workflow.star",
			Content: "load(\"missing.star\", \"value\")\n",
		},
	))
	if err == nil || !strings.Contains(err.Error(), `loads missing script "missing.star"`) {
		t.Fatalf("Validate() error = %v, want missing closure error", err)
	}
}

func TestValidate_RejectsLoadCycle(t *testing.T) {
	for _, tc := range []struct {
		name  string
		files []ScriptBundleFile
	}{
		{"self", []ScriptBundleFile{
			{Path: "scripts/one.star", Content: "load(\"one.star\", \"one\")\n"},
		}},
		{"mutual", []ScriptBundleFile{
			{Path: "scripts/one.star", Content: "load(\"two.star\", \"two\")\none = two\n"},
			{Path: "scripts/two.star", Content: "load(\"one.star\", \"one\")\ntwo = one\n"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Validate(t.Context(), validPayload(tc.files...))
			if err == nil || !strings.Contains(err.Error(), "contains a cycle") {
				t.Fatalf("Validate() error = %v, want cycle error", err)
			}
		})
	}
}

func TestValidate_RejectsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := Validate(ctx, validPayload(
		ScriptBundleFile{Path: "scripts/example.star", Content: "value = 1\n"},
	))
	if err != context.Canceled {
		t.Fatalf("Validate() error = %v, want context.Canceled", err)
	}
}

func TestValidate_RejectsUnsupportedPayloadVersion(t *testing.T) {
	payload := validPayload(
		ScriptBundleFile{Path: "scripts/example.star", Content: "value = 1\n"},
	)
	payload.SchemaVersion = 2
	_, err := Validate(context.Background(), payload)
	if err == nil || !strings.Contains(err.Error(), "unsupported payload schema_version 2") {
		t.Fatalf("Validate() error = %v, want payload schema error", err)
	}
}

func validPayload(files ...ScriptBundleFile) ScriptBundlePayload {
	return ScriptBundlePayload{
		SchemaVersion: PayloadSchemaVersion,
		Manifest: ScriptBundleManifest{
			SchemaVersion: ManifestSchemaVersion,
			Scripts:       ScriptSelection{Root: DefaultScriptsRoot},
		},
		Files: files,
	}
}

func scriptNames(scripts []Script) []string {
	names := make([]string, len(scripts))
	for i, script := range scripts {
		names[i] = script.Name
	}
	return names
}
