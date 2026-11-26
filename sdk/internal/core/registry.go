package core

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/sdk/converter"
)

var (
	errorType      = reflect.TypeOf((*error)(nil)).Elem()
	wfContextType  = reflect.TypeOf((*Context)(nil)).Elem()
	stdContextType = reflect.TypeOf((*context.Context)(nil)).Elem()
)

// fnInfo is a validated workflow or activity function.
type fnInfo struct {
	name   string
	fn     reflect.Value
	typ    reflect.Type
	hasCtx bool // activities: first parameter is context.Context
}

// argTypes returns the types of the user-supplied arguments.
func (f *fnInfo) argTypes() []reflect.Type {
	start := 0
	if f.hasCtx {
		start = 1
	}
	out := make([]reflect.Type, 0, f.typ.NumIn()-start)
	for i := start; i < f.typ.NumIn(); i++ {
		out = append(out, f.typ.In(i))
	}
	return out
}

// Registry maps type names to workflow and activity functions.
type Registry struct {
	mu         sync.RWMutex
	workflows  map[string]*fnInfo
	activities map[string]*fnInfo
}

// NewRegistry creates an empty registry.
func NewRegistry() *Registry {
	return &Registry{workflows: map[string]*fnInfo{}, activities: map[string]*fnInfo{}}
}

// FuncName derives a type name from a function: the identifier after the
// last dot, e.g. "github.com/x/payments.ChargeCard" → "ChargeCard".
func FuncName(fn any) (string, error) {
	v := reflect.ValueOf(fn)
	if v.Kind() != reflect.Func {
		return "", fmt.Errorf("expected a function, got %T", fn)
	}
	full := runtime.FuncForPC(v.Pointer()).Name()
	name := full[strings.LastIndex(full, ".")+1:]
	name = strings.TrimSuffix(name, "-fm") // method values
	if i := strings.Index(name, "["); i >= 0 {
		name = name[:i] // generic instantiation
	}
	if name == "" || strings.HasPrefix(name, "func") || strings.Trim(name, "0123456789") == "" {
		return "", fmt.Errorf("cannot derive a name for anonymous function %s; register it with an explicit name", full)
	}
	return name, nil
}

// RegisterWorkflow validates and registers fn: func(Context, args...) (R, error) | error.
func (r *Registry) RegisterWorkflow(fn any, name string) error {
	info, err := validate(fn, name, true)
	if err != nil {
		return fmt.Errorf("register workflow: %w", err)
	}
	return r.add(r.workflows, "workflow", info)
}

// RegisterActivity validates and registers fn: func([context.Context,] args...) (R, error) | error.
func (r *Registry) RegisterActivity(fn any, name string) error {
	info, err := validate(fn, name, false)
	if err != nil {
		return fmt.Errorf("register activity: %w", err)
	}
	return r.add(r.activities, "activity", info)
}

func (r *Registry) add(m map[string]*fnInfo, kind string, info *fnInfo) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := m[info.name]; dup {
		return fmt.Errorf("register %s: %q is already registered", kind, info.name)
	}
	m[info.name] = info
	return nil
}

func (r *Registry) workflow(name string) (*fnInfo, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	f, ok := r.workflows[name]
	return f, ok
}

func (r *Registry) activity(name string) (*fnInfo, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	f, ok := r.activities[name]
	return f, ok
}

// WorkflowTypes and ActivityTypes list registered names (for diagnostics).
func (r *Registry) WorkflowTypes() []string { return r.names(r.workflows) }
func (r *Registry) ActivityTypes() []string { return r.names(r.activities) }

func (r *Registry) names(m map[string]*fnInfo) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func validate(fn any, name string, isWorkflow bool) (*fnInfo, error) {
	v := reflect.ValueOf(fn)
	if v.Kind() != reflect.Func || v.IsNil() {
		return nil, fmt.Errorf("expected a function, got %T", fn)
	}
	t := v.Type()
	if name == "" {
		var err error
		if name, err = FuncName(fn); err != nil {
			return nil, err
		}
	}
	if t.IsVariadic() {
		return nil, fmt.Errorf("%s: variadic functions are not supported", name)
	}
	info := &fnInfo{name: name, fn: v, typ: t}

	if isWorkflow {
		if t.NumIn() < 1 || t.In(0) != wfContextType {
			return nil, fmt.Errorf("%s: first parameter must be workflow.Context", name)
		}
		info.hasCtx = true
	} else if t.NumIn() > 0 && t.In(0) == stdContextType {
		info.hasCtx = true
	}
	for _, at := range info.argTypes() {
		if at == wfContextType || at == stdContextType {
			return nil, fmt.Errorf("%s: a context may only be the first parameter", name)
		}
	}
	switch t.NumOut() {
	case 1:
		if t.Out(0) != errorType {
			return nil, fmt.Errorf("%s: must return error or (T, error)", name)
		}
	case 2:
		if t.Out(1) != errorType {
			return nil, fmt.Errorf("%s: second result must be error", name)
		}
	default:
		return nil, fmt.Errorf("%s: must return error or (T, error)", name)
	}
	return info, nil
}

// decodeArgs decodes payloads into the function's argument types.
func decodeArgs(dc converter.DataConverter, f *fnInfo, input *dfv1.Payloads) ([]reflect.Value, error) {
	types := f.argTypes()
	ps := input.GetPayloads()
	if len(ps) != len(types) {
		return nil, fmt.Errorf("%s expects %d argument(s), got %d", f.name, len(types), len(ps))
	}
	out := make([]reflect.Value, len(types))
	for i, at := range types {
		ptr := reflect.New(at)
		if err := dc.FromPayload(ps[i], ptr.Interface()); err != nil {
			return nil, fmt.Errorf("%s argument %d: %w", f.name, i, err)
		}
		out[i] = ptr.Elem()
	}
	return out, nil
}

// encodeResults turns a call's return values into (payloads, error).
func encodeResults(dc converter.DataConverter, outs []reflect.Value) (*dfv1.Payloads, error) {
	errV := outs[len(outs)-1]
	if !errV.IsNil() {
		return nil, errV.Interface().(error)
	}
	if len(outs) == 1 {
		return nil, nil
	}
	p, err := converter.ToPayloads(dc, outs[0].Interface())
	if err != nil {
		return nil, NewNonRetryableApplicationError("cannot encode result", "ResultEncodingError", err)
	}
	return p, nil
}

// errArgumentDecode is wrapped into a non-retryable failure: bad input will
// never decode on a retry either.
var errArgumentDecode = errors.New("argument decode error")
