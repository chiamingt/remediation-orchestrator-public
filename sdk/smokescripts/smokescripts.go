// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package smokescripts serves module-registered smoke-test Starlark scripts
// directly from the binary's embedded files instead of the script-store
// database.
//
// Smoke tests are test logic that ships with the binary and changes only on
// deploy, so they don't want DB versioning, blue-green routing, or run
// indexing -- those exist for operator-authored workflow scripts. Seeding them
// into the DB on every boot was pure overhead and a source of drift and
// startup noise (entrypoint registration failing against the empty global
// runtime). This overlay removes that: it answers script reads for embedded
// smoke-test scripts from memory and delegates everything else to the wrapped
// store.
//
// Scripts resolve both by name (dispatch-time compile) and by a deterministic
// name-derived ID (worker-time execution). The dispatcher pins that ID on the
// workflow so the worker takes the by-ID load path and bypasses blue-green
// version selection, which has no meaning for an embedded single-version
// script.
//
// Embedded smoke scripts must be self-contained: load() is not supported,
// because dependency resolution walks the script store and embedded scripts
// don't live there. NewStore rejects any embedded script with a load()
// statement at startup so the constraint fails loudly rather than at dispatch.
package smokescripts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"path"
	"strings"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

// scriptIDNamespace namespaces the deterministic UUIDs derived from script
// names so embedded smoke-test IDs are stable across processes and never
// collide with randomly-generated DB script UUIDs.
var scriptIDNamespace = uuid.MustParse("5f9b6d1e-3c2a-4b8e-9f1d-2a6c4e8b0d37")

// ID returns the deterministic script ID for an embedded smoke-test script of
// the given name. It is name-derived (not content-derived) so the ID is stable
// across deploys that change the script body; the dispatcher pins this ID on
// the workflow and the Store overlay answers GetScript for it.
func ID(name string) uuid.UUID {
	return uuid.NewSHA1(scriptIDNamespace, []byte(name))
}

// ScopedName returns the module-scoped identifier for an embedded smoke-test
// script. Smoke scripts are addressed by this name (and its name-derived ID via
// ID), so scoping by module lets every module ship a file with the same
// basename (e.g. "smoketest.star") without colliding in the overlay maps or
// tripping NewStore's duplicate-name guard at startup. The dispatcher builds
// the same scoped name from the test's module and script name when it pins the
// script ID, so the by-ID load path resolves to the right module's script.
//
// The module and script name are joined with "." so the result carries at least
// two periods (e.g. "ssh.smoketest.star"). User script uploads must have exactly
// one period (see the script upload handler), so this form is
// structurally impossible to create as a user script -- the overlay can never
// shadow a legitimately uploaded script. IsReservedScriptName enforces the same
// reservation defensively at write time.
func ScopedName(moduleName, scriptName string) string {
	return moduleName + "." + scriptName
}

// store overlays a base store.Store, answering script reads for embedded
// smoke-test scripts from memory and delegating all other calls (promoted from
// the embedded interface) to the base store.
type overlayStore struct {
	store.Store
	byName map[string]*scriptrt.Script
	byID   map[uuid.UUID]*scriptrt.Script
}

// NewStore wraps base so that module-registered smoke-test scripts resolve from
// the embedded files instead of the database. All non-smoke-test reads and
// every write fall through to base unchanged.
func NewStore(base store.Store) (store.Store, error) {
	return newStore(base, modules.ListRegisteredSmokeTestScripts())
}

// newStore builds the overlay from an explicit registration list. NewStore
// passes the process-global registry; tests pass their own registrations so
// they exercise NewStore without mutating (or depending on the ordering of)
// the shared global registry.
func newStore(base store.Store, regs []modules.RegisteredSmokeTestScripts) (store.Store, error) {
	byName := map[string]*scriptrt.Script{}
	byID := map[uuid.UUID]*scriptrt.Script{}

	for _, reg := range regs {
		walkErr := fs.WalkDir(reg.Files, ".", func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(p, ".star") {
				return nil
			}
			contents, readErr := fs.ReadFile(reg.Files, p)
			if readErr != nil {
				return fmt.Errorf("read embedded smoke script %q: %w", p, readErr)
			}
			// Scope the script identity by module so two modules can each ship a
			// file with the same basename (e.g. "smoketest.star") without
			// colliding here or at dispatch.
			name := ScopedName(reg.ModuleName, path.Base(p))
			if existing, dup := byName[name]; dup {
				return fmt.Errorf("duplicate embedded smoke script name %q (modules registered conflicting files; existing id %s)", name, existing.ID)
			}
			// Embedded scripts can't resolve load() (dependency resolution walks
			// the script store, where they don't live), so reject them at startup
			// instead of failing cryptically when the test is dispatched.
			loads, parseErr := scriptrt.ExtractLoadScriptNames(name, string(contents))
			if parseErr != nil {
				return fmt.Errorf("parse embedded smoke script %q: %w", name, parseErr)
			}
			if len(loads) > 0 {
				return fmt.Errorf("embedded smoke script %q uses load(%v); embedded smoke scripts must be self-contained", name, loads)
			}
			sum := sha256.Sum256(contents)
			sc := &scriptrt.Script{
				ID:             ID(name),
				Name:           name,
				Contents:       string(contents),
				ContentsSHA256: hex.EncodeToString(sum[:]),
				TenantUUID:     tenant.DefaultTenantUUID,
			}
			byName[name] = sc
			byID[sc.ID] = sc
			return nil
		})
		if walkErr != nil {
			return nil, fmt.Errorf("load embedded smoke scripts for module %q: %w", reg.ModuleName, walkErr)
		}
	}

	return &overlayStore{Store: base, byName: byName, byID: byID}, nil
}

func (o *overlayStore) GetLatestVersionOfScript(ctx context.Context, name string) (*scriptrt.Script, error) {
	if sc, ok := o.byName[name]; ok {
		return sc, nil
	}
	return o.Store.GetLatestVersionOfScript(ctx, name)
}

func (o *overlayStore) GetScript(ctx context.Context, id uuid.UUID) (*scriptrt.Script, error) {
	if sc, ok := o.byID[id]; ok {
		return sc, nil
	}
	return o.Store.GetScript(ctx, id)
}

// IsReservedScriptName reports whether name is served by an embedded smoke-test
// script. The script upload handler rejects uploads with a
// reserved name so a user script can never be shadowed by the overlay (the
// overlay resolves embedded names before the base store on read).
func (o *overlayStore) IsReservedScriptName(name string) bool {
	_, ok := o.byName[name]
	return ok
}
