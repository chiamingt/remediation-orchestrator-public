// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt/docstring"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type ArgType struct {
	Name       string `json:"name"`
	Type       string `json:"type"`
	Doc        string `json:"doc"`
	Optional   bool   `json:"optional,omitempty"`
	Deprecated bool   `json:"deprecated,omitempty"`

	Positional bool `json:"positional,omitempty"`
	Position   int  `json:"position"`

	ReflectType reflect.Type `json:"-"`
	Default     any          `json:"-"`
}

// toStarValue is used to convert an arg passed by JSON to a Starlark value.
// Since the value comes from JSON, we cannot just use scriptrt.toStarValue()
// because we must know the arg's stated type.
func (at *ArgType) toStarValue(rt *Runtime, argType string, value any) (starlark.Value, error) {
	v := reflect.ValueOf(value)

	// Check if this is a custom Starlark type.
	if star, err := rt.GetStarType(argType); err == nil {
		basicType := star.ReflectType().Kind()

		if basicType == reflect.Struct {
			if reflect.PointerTo(star.ReflectType()).Implements(reflect.TypeFor[json.Unmarshaler]()) {
				// type implements json.Unmarshaler, so re-serialize value and rehydrate it into the type.
				valbytes, err := json.Marshal(value)
				if err != nil {
					return nil, fmt.Errorf("couldn't marshal value to JSON representation for star type %s: %w", argType, err)
				}
				if len(valbytes) > 0 {
					newStar := reflect.New(star.ReflectType()).Interface()
					if err := json.Unmarshal(valbytes, newStar); err != nil {
						return starlark.None, fmt.Errorf("couldn't unmarshal JSON representation of star type %s: %w", argType, err)
					}
					return toStarValue(rt, reflect.ValueOf(newStar))
				}
			}

			valMap, ok := value.(map[string]any)
			if !ok {
				return starlark.None, fmt.Errorf("expected map for struct star type %s: %v", argType, value)
			}

			foundAttrs := star.Attrs()
			attrs := make(map[string]starlark.Value)

			// Reference the type's attribute names so that we're not converting arbitrary keys.
			for name, attr := range wfutil.Iterate(foundAttrs) {
				attrType, err := attr.StarType(rt)
				if err != nil {
					return starlark.None, fmt.Errorf("couldn't get star type for attr %s: %w", name, err)
				}
				val, ok := valMap[name]
				if !ok {
					continue
				}
				if typ := attr.ReflectType(); val == nil && typ != nil && typ.Kind() == reflect.Pointer {
					attrs[name] = starlark.None
					continue
				}
				starVal, err := at.toStarValue(rt, attrType, val)
				if err != nil {
					return starlark.None, fmt.Errorf("couldn't convert attr %s to starlark value: %w", name, err)
				}
				attrs[name] = starVal
			}

			starType, err := star.StarType(rt)
			if err != nil {
				return starlark.None, fmt.Errorf("couldn't get star type for %s: %w", argType, err)
			}

			return newWrapperStruct(value, starType, attrs), nil
		} else {
			starType, err := toStarType(rt, basicType.String())
			if err != nil {
				return starlark.None, fmt.Errorf("couldn't get basic type for star type %s (%s): %w", argType, basicType, err)
			}
			return at.toStarValue(rt, starType, value)
		}
	}

	switch argType {
	case "string":
		reflected, err := convertReflectValue(v, reflect.TypeFor[string]())
		if err != nil {
			return starlark.None, fmt.Errorf("couldn't convert to string: %w", err)
		}
		return toStarValue(rt, reflected)
	case "int":
		reflected, err := convertReflectValue(v, reflect.TypeFor[int]())
		if err != nil {
			return starlark.None, fmt.Errorf("couldn't convert to int: %w", err)
		}
		return toStarValue(rt, reflected)
	case "float":
		reflected, err := convertReflectValue(v, reflect.TypeFor[float64]())
		if err != nil {
			return starlark.None, fmt.Errorf("couldn't convert to float: %w", err)
		}
		return toStarValue(rt, reflected)
	case "bool":
		reflected, err := convertReflectValue(v, reflect.TypeFor[bool]())
		if err != nil {
			return starlark.None, fmt.Errorf("couldn't convert to bool: %w", err)
		}
		return toStarValue(rt, reflected)
	case "time":
		toTime, err := time.Parse(time.RFC3339, v.String())
		if err != nil {
			return starlark.None, fmt.Errorf("couldn't convert to time: %w", err)
		}
		return toStarValue(rt, reflect.ValueOf(toTime))
	case "any":
		reflected, err := convertReflectValue(v, reflect.TypeFor[any]())
		if err != nil {
			return starlark.None, fmt.Errorf("couldn't convert to any: %w", err)
		}
		return toStarValue(rt, reflected)
	}

	// allow converting nil into lists as well
	if strings.HasPrefix(argType, "list[") && (!v.IsValid() || v.Kind() == reflect.Slice) {
		startIdx := strings.Index(argType, "[")
		endIdx := strings.LastIndex(argType, "]")
		if startIdx == -1 || endIdx == -1 {
			return starlark.None, fmt.Errorf("invalid list type: %s", argType)
		}
		innerType := argType[startIdx+1 : endIdx]
		l := make([]starlark.Value, 0)
		if v.Kind() == reflect.Slice {
			for i := range v.Len() {
				starVal, err := at.toStarValue(rt, innerType, v.Index(i).Interface())
				if err != nil {
					return starlark.None, fmt.Errorf("couldn't convert list item %d to starlark value: %w", i, err)
				}
				l = append(l, starVal)
			}
		}
		return starlark.NewList(l), nil
	}

	if strings.HasPrefix(argType, "dict[") && v.Kind() == reflect.Map {
		startIdx := strings.Index(argType, "[")
		endIdx := strings.LastIndex(argType, "]")
		if startIdx == -1 || endIdx == -1 {
			return starlark.None, fmt.Errorf("invalid dict type: %s", argType)
		}
		keyIdx := strings.Index(argType, ":")
		if keyIdx == -1 {
			return starlark.None, fmt.Errorf("invalid dict type: %s", argType)
		}
		keyType := argType[startIdx+1 : keyIdx]
		valType := argType[keyIdx+1 : endIdx]

		d := starlark.NewDict(0)

		mapKeys := v.MapKeys()
		slices.SortFunc(mapKeys, func(a, b reflect.Value) int {
			return strings.Compare(a.String(), b.String())
		})

		for _, key := range mapKeys {
			keyStarVal, err := at.toStarValue(rt, keyType, key.Interface())
			if err != nil {
				return starlark.None, fmt.Errorf("couldn't convert dict key %s to starlark value: %w", key, err)
			}

			valStarVal, err := at.toStarValue(rt, valType, v.MapIndex(key).Interface())
			if err != nil {
				return starlark.None, fmt.Errorf("couldn't convert dict value %s to starlark value: %w", keyStarVal, err)
			}

			err = d.SetKey(keyStarVal, valStarVal)
			if err != nil {
				return starlark.None, fmt.Errorf("couldn't set dict key %s=%s: %w", keyStarVal, valStarVal, err)
			}
		}

		return d, nil
	}

	return starlark.None, fmt.Errorf("couldn't convert arg type %s to starlark value", argType)
}

type ArgTypes struct {
	Args                map[string]ArgType `json:"args"`
	PositionalArgsOrder []string           `json:"positional_args_order"`
}

// NewArgTypes creates ArgTypes based on the docstring of the given Starlark function.
func NewArgTypes(rt *Runtime, fn *starlark.Function) (ArgTypes, error) {
	docstring := fn.Doc()

	argTypes := ArgTypes{}
	if err := argTypes.setTypesFromDocstring(rt, docstring); err != nil {
		return ArgTypes{}, err
	}
	return argTypes, nil
}

func (at *ArgTypes) Copy() ArgTypes {
	copy := ArgTypes{}
	copy.Args = make(map[string]ArgType)
	copy.PositionalArgsOrder = make([]string, len(at.PositionalArgsOrder))
	for i, arg := range at.PositionalArgsOrder {
		copy.PositionalArgsOrder[i] = arg
	}

	for name, arg := range wfutil.Iterate(at.Args) {
		copy.Args[name] = arg
	}

	return copy
}

func (at *ArgTypes) setTypesFromDocstring(rt *Runtime, fnDocstring string) error {
	parsed := docstring.Parse(fnDocstring)
	at.Args = make(map[string]ArgType)
	at.PositionalArgsOrder = []string{}

	for idx, field := range parsed.Args() {
		// Track positional arguments by index
		if err := at.AddArgType(rt, field.Name, field.Type, field.Desc, false, true, idx); err != nil {
			return err
		}
	}
	for idx, field := range parsed.FieldsBlock("Kwargs").Fields {
		if err := at.AddArgType(rt, field.Name, field.Type, field.Desc, true, false, idx); err != nil {
			return err
		}
	}
	return nil
}

// AddArgType defines the type for an argument.
func (at *ArgTypes) AddArgType(rt *Runtime, name string, starType string, doc string, optional bool, positional bool, position int) error {
	reflectType, err := toReflectType(rt, starType)
	if err != nil {
		return fmt.Errorf("couldn't get reflect type for starlark type %s: %w", starType, err)
	}

	at.Args[name] = ArgType{Name: name, Type: starType, Doc: doc, Optional: optional, Positional: positional, Position: position, ReflectType: reflectType}
	if positional {
		at.PositionalArgsOrder = append(at.PositionalArgsOrder, name)
	}
	return nil
}

// GetArgType retrieves the type of the specified argument.
func (at *ArgTypes) GetArgType(name string) (ArgType, error) {
	arg, ok := at.Args[name]
	if !ok {
		return ArgType{}, fmt.Errorf("argument %s not found", name)
	}
	return arg, nil
}

// GetPositionalArgs returns the positional arguments in the defined order.
func (at *ArgTypes) GetPositionalArgs() []ArgType {
	var positionalArgs []ArgType
	for _, argName := range at.PositionalArgsOrder {
		positionalArgs = append(positionalArgs, at.Args[argName])
	}

	return positionalArgs
}

// WorkflowArgumentError identifies an invalid workflow argument. Message is
// suitable for clients and omits the supplied value and conversion details.
type WorkflowArgumentError struct {
	Message string
	cause   error
}

func (e *WorkflowArgumentError) Error() string {
	if e.cause != nil {
		return e.cause.Error()
	}
	return e.Message
}

func (e *WorkflowArgumentError) Unwrap() error { return e.cause }

// Validate validates the given arguments against the defined types.
func (at *ArgTypes) Validate(rt *Runtime, args map[string]any) error {
	positionalArgs := at.GetPositionalArgs()
	for _, argType := range positionalArgs {
		if _, ok := args[argType.Name]; !ok && !argType.Optional {
			return &WorkflowArgumentError{Message: fmt.Sprintf("missing required positional argument: %s", argType.Name)}
		}
	}

	for name, value := range wfutil.Iterate(args) {
		argType, err := at.GetArgType(name)
		if err != nil {
			return &WorkflowArgumentError{Message: "unknown workflow argument", cause: err}
		}

		v := reflect.ValueOf(value)
		// A null argument has no type to check, so it is valid when conversion accepts it. Scalars,
		// any and lists take their zero value.
		if !v.IsValid() {
			if _, err := argType.toStarValue(rt, argType.Type, value); err != nil {
				return &WorkflowArgumentError{
					Message: fmt.Sprintf("argument %s must be %s, got null", name, argType.Type),
					cause:   fmt.Errorf("couldn't validate null arg %s with type %s: %w", name, argType.Type, err),
				}
			}
			continue
		}

		if v.Type() == argType.ReflectType || v.Type() == reflect.PointerTo(argType.ReflectType) {
			continue
		}

		if _, err := convertReflectValue(v, argType.ReflectType); err == nil {
			continue
		}

		if _, err := argType.toStarValue(rt, argType.Type, value); err == nil {
			continue
		}

		return &WorkflowArgumentError{
			Message: fmt.Sprintf("couldn't validate arg %s with type %s", name, argType.Type),
			cause:   fmt.Errorf("couldn't validate arg %s with type %s (passed in type %s with value %+v)", name, argType.Type, v.Type().String(), value),
		}
	}

	return nil
}

type Args struct {
	Positional map[string]any `json:"positional"`
	Keyword    map[string]any `json:"keyword"`
	Types      ArgTypes       `json:"arg_types"`
}

// NewArgsFromMap creates a new Args from a map input.
func (at *ArgTypes) NewArgsFromMap(rt *Runtime, rawArgs map[string]any) (*Args, error) {
	if err := at.Validate(rt, rawArgs); err != nil {
		return nil, fmt.Errorf("failed to validate args provided: %w", err)
	}

	args := &Args{
		Positional: make(map[string]any),
		Keyword:    make(map[string]any),
		Types:      *at,
	}

	for name, value := range wfutil.Iterate(rawArgs) {
		argType, err := at.GetArgType(name)
		if err != nil {
			return nil, err
		}

		if argType.Positional {
			args.Positional[name] = value
		} else {
			args.Keyword[name] = value
		}
	}

	return args, nil
}

// NewArgsFromMap creates a new Args from a map input and known ArgTypes.
func NewArgsFromMap(rt *Runtime, fn *starlark.Function, rawArgs map[string]any) (*Args, error) {
	argTypes, err := NewArgTypes(rt, fn)
	if err != nil {
		return nil, fmt.Errorf("error constructing args for function %q: %w", fn.Name(), err)
	}

	return argTypes.NewArgsFromMap(rt, rawArgs)
}

// ToStarlarkTuple converts Args to a starlark.Tuple.
func (a *Args) ToStarlarkTuple(rt *Runtime) (starlark.Tuple, []starlark.Tuple, error) {
	var starArgs []starlark.Value

	// Add positional arguments in the defined order
	positionalArgs := a.Types.GetPositionalArgs()
	for _, argType := range positionalArgs {
		value, ok := a.Positional[argType.Name]
		if !ok {
			if argType.Optional {
				continue
			}
			return nil, nil, fmt.Errorf("missing required positional argument: %s", argType.Name)
		}
		starValue, err := argType.toStarValue(rt, argType.Type, value)
		if err != nil {
			return nil, nil, fmt.Errorf("couldn't convert positional arg %s to starlark value: %w", argType.Name, err)
		}
		starArgs = append(starArgs, starValue)
	}

	// Add keyword arguments
	var kwargs []starlark.Tuple
	for name, value := range wfutil.Iterate(a.Keyword) {
		argType, err := a.Types.GetArgType(name)
		if err != nil {
			return nil, nil, fmt.Errorf("couldn't get arg type for keyword arg %s: %w", name, err)
		}
		starValue, err := argType.toStarValue(rt, argType.Type, value)
		if err != nil {
			return nil, nil, fmt.Errorf("couldn't convert keyword arg %s to starlark value: %w", name, err)
		}
		kwargs = append(kwargs, starlark.Tuple{starlark.String(name), starValue})
	}

	return starlark.Tuple(starArgs), kwargs, nil
}

// Copy returns a deep copy of the Args object.
func (a *Args) Copy() *Args {
	positional := make(map[string]any)
	for name, value := range wfutil.Iterate(a.Positional) {
		positional[name] = value
	}

	keyword := make(map[string]any)
	for name, value := range wfutil.Iterate(a.Keyword) {
		keyword[name] = value
	}
	return &Args{
		Positional: positional,
		Keyword:    keyword,
		Types:      a.Types.Copy(),
	}
}

// AddKwarg adds a keyword argument to the Args object.
// It is used to add additional keyword arguments that were not part of the original call.
// An argument its types declare under Kwargs goes with the keyword arguments, since
// ToStarlarkTuple passes only the positional arguments its types declare.
func (a *Args) AddKwarg(name string, value any) {
	if argType, ok := a.Types.Args[name]; ok && !argType.Positional {
		if a.Keyword == nil {
			a.Keyword = make(map[string]any)
		}
		a.Keyword[name] = value
		return
	}
	if a.Positional == nil {
		a.Positional = make(map[string]any)
	}
	a.Positional[name] = value
}

func (a *Args) MarshalJSON() ([]byte, error) {
	positional, err := marshalStarJSON(a.Positional)
	if err != nil {
		return nil, fmt.Errorf("couldn't marshal positional args: %w", err)
	}

	keyword, err := marshalStarJSON(a.Keyword)
	if err != nil {
		return nil, fmt.Errorf("couldn't marshal keyword args: %w", err)
	}

	m := map[string]any{
		"positional": json.RawMessage(positional),
		"keyword":    json.RawMessage(keyword),
		"arg_types":  a.Types,
	}

	return json.Marshal(m)
}
