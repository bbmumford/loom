/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */
package handlers

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bbmumford/loom/internal/securityctx"
	"github.com/bbmumford/loom/pkg/rpc/effect"
	"github.com/bbmumford/loom/pkg/rpc/scope"
	"github.com/bbmumford/loom/pkg/trace"
	"github.com/bbmumford/loom/ports"
)

// ---------------------------------------------------------------------------
// Handler interfaces: HandlerMeta plus one interface per dispatch mode
// ---------------------------------------------------------------------------

// Scope is the opaque scope label a handler declares at registration. It is the
// same type the rpc package exposes as rpc.ScopeTag: both name the single
// declaration in pkg/rpc/scope, so a value crosses between them without
// conversion and the two surfaces cannot drift.
//
// loom assigns a label no meaning. It reads only ScopeNone (the enforcement
// opt-out) and the two non-declarable sentinels; every other label is handed
// unread to the consumer's PresencePolicy, which decides what it requires.
type Scope = scope.ScopeTag

// Scope* forward to the canonical constants in pkg/rpc/scope, which is also
// where a new label must be declared — declaring one here instead would make
// this surface and rpc.Scope* disagree.
const (
	ScopeNone = scope.ScopeNone // Opts out of scope enforcement.

	// The declarable tags, each naming what must be present on the identity.
	ScopeAllowlisted     = scope.ScopeAllowlisted     // partition the policy admits
	ScopePartition       = scope.ScopePartition       // partition present
	ScopeWithinPartition = scope.ScopeWithinPartition // partition present (evaluated as ScopePartition)
	ScopeSubject         = scope.ScopeSubject         // partition + authenticated subject

	// ScopeUnknown is the fail-closed sentinel for a scope the scope package does
	// not recognise. validateScope rejects any handler bound to it, so holding it
	// denies instead of reading as "no scope required".
	//
	// No code converts a caller-supplied value into a scope tag, so a handler
	// holds it only by declaring it, and registerMeta refuses that declaration
	// (scope.IsDeclared). It is the value a conversion must return for an input
	// it does not recognise, because that value already denies.
	ScopeUnknown = scope.ScopeUnknown
)

// HandlerMeta contains metadata common to all handler types.
// Both RPCHandler and TaskHandler embed this interface.
type HandlerMeta interface {
	// Name returns the operation name the registry keys on (e.g.
	// "example.<domain>.<Op>")
	Name() string

	// Role returns the domain role (e.g., "auth", "identity", "notify")
	Role() string

	// RequiresAuth returns true if operation needs authentication
	RequiresAuth() bool

	// AllowedAuthTypes returns acceptable authentication methods. The
	// ports.AuthValidator compares each value, as a string, with the
	// authentication type it reads from the context, so values use that
	// validator's spelling (e.g. "session", "mtls", "api-key", "bearer",
	// "dev"). Empty slice = any auth type accepted (if RequiresAuth is true).
	AllowedAuthTypes() []string

	// Scopes returns required JWT scopes (e.g., ["auth.login"])
	Scopes() []string

	// Scope returns the opaque presence tier the handler requires.
	// Returns ScopeNone for deliberately unrestricted handlers. The zero
	// value is invalid and registration rejects it.
	Scope() Scope

	// AllowedPartitions returns the partition values the handler was declared
	// with (the wrappers' WithScope allowed argument). validateScope does not
	// read it, and neither does the loom-local AuthValidator
	// (securityctx.Default): it reaches a composition root's AuthValidator
	// through ports.SecureHandler, and only that validator can act on it.
	AllowedPartitions() []string
}

// RequirementDeclarer is an optional interface a HandlerMeta implements to
// declare an authorization Requirement (a capability or nexus arm) instead of
// relying on its scope tag. validateScope judges a non-nil Requirement only
// through the registry's authorization policy (SetAuthzPolicy), exactly as
// pkg/rpc EnforceScope does for the HTTP registry; a handler that declares
// none, or returns nil, is judged by its scope tag as before.
type RequirementDeclarer interface {
	Requirement() *scope.Requirement
}

// AdvertDeclarer is an optional interface a HandlerMeta implements when the
// requirement its peer-record advert states differs from the Requirement its own
// gate judges: a wrapper that leaves an arm to the handler it delegates to
// declares the delegate's full Requirement here, so every holder of the
// operation advertises it alike (node's RoleTable compares holders' adverts
// before it picks one). node's publication reads it, else RequirementDeclarer.
type AdvertDeclarer interface {
	AdvertisedRequirement() *scope.Requirement
}

// EffectDeclarer is an optional interface a HandlerMeta implements to declare
// its operation's effect class. RPCServer reads it, through EffectOf, before it
// runs a request locally after a forward whose outcome is unknown; a
// HandlerMeta that does not implement it is Unsafe.
type EffectDeclarer interface {
	Effect() effect.Class
}

// EffectOf returns the effect class meta declares, and effect.Unsafe when meta
// is nil or declares none.
func EffectOf(meta HandlerMeta) effect.Class {
	if d, ok := meta.(EffectDeclarer); ok {
		return d.Effect()
	}
	return effect.Unsafe
}

// RPCHandler handles synchronous request/response operations.
type RPCHandler interface {
	HandlerMeta
	ExecuteRPC(ctx context.Context, req *RPCRequest) (*RPCResponse, error)
}

// TaskHandler handles asynchronous/fire-and-forget operations.
type TaskHandler interface {
	HandlerMeta
	ExecuteTask(ctx context.Context, task *Task) (*TaskResult, error)
}

// StreamHandler handles long-lived bidirectional, server-stream, or client-stream
// operations, opened through HandlerRegistry.DispatchStream.
//
// StreamHandler does NOT use GenericWrapper — streams have no single request/response
// cycle. Middleware fires Before() on stream open and After() on stream close, but
// the stream itself is unmediated.
type StreamHandler interface {
	HandlerMeta
	HandleStream(ctx context.Context, stream MessageStream) error
}

// MessageStream abstracts the underlying transport for streaming handlers.
// Implementations may wrap WebSocket, VL1 session, gRPC stream, etc.
type MessageStream interface {
	// Send writes a payload to the remote end.
	Send(payload []byte) error

	// Recv blocks until a payload is received or the stream closes.
	Recv() ([]byte, error)

	// Context returns the stream's context, which is canceled on close.
	Context() context.Context

	// Close terminates the stream from this end.
	Close() error
}

// DualHandler supports both sync and async dispatch (rare).
type DualHandler interface {
	RPCHandler
	TaskHandler
}

// ---------------------------------------------------------------------------
// Request / Response types
// ---------------------------------------------------------------------------

// RPCRequest represents a direct RPC call
type RPCRequest struct {
	ID        string                 `json:"id"`        // Request ID (idempotency)
	Handler   string                 `json:"handler"`   // "example.<domain>.<Op>"
	Payload   []byte                 `json:"payload"`   // Proto-encoded operation data
	Context   map[string]interface{} `json:"context"`   // Session, trace IDs
	Timeout   time.Duration          `json:"timeout"`   // Max execution time
	SessionID string                 `json:"sessionId"` // Optional session identifier
	TraceID   string                 `json:"traceId"`   // Optional trace identifier
}

// RPCResponse represents the result of an RPC call
type RPCResponse struct {
	ID       string                 `json:"id"`       // Matches request ID
	Success  bool                   `json:"success"`  // Operation result
	Payload  []byte                 `json:"payload"`  // Proto-encoded response data
	Error    string                 `json:"error"`    // Error message if failed
	Latency  time.Duration          `json:"latency"`  // Execution time
	Metadata map[string]interface{} `json:"metadata"` // Extra context

	// Denied is the refusal of the caller's authority behind a failed response,
	// an error wrapping scope.ErrDenied whose text is Error, and nil for every
	// other outcome (see Denial). dispatchRPC sets it for its execution auth's
	// refusal (executionAuthRefusal), its scope gate and a middleware's refusal,
	// and pkg/rpc's registryShim for a Func's; dispatchRPC also sets it on a
	// failed response an After hook answered such a refusal with
	// (keepRefusalKind). Error alone would reach every reader as a plain
	// string, so Outcome, the one reading of a dispatch result, hands Denied on
	// as the failure: RPCServer.executeLocal stamps it on the wire response
	// (dispatch.StampDenial), and node's local dispatcher and
	// dispatch.LocalCaller return it. An HTTP bridge then answers the refusal
	// 403 whichever of them carried it.
	Denied error `json:"-"`

	// Conflict is the handler's conflict with the state it holds behind a
	// failed response, an error wrapping scope.ErrConflict and not
	// scope.ErrDenied whose text is Error, and nil for every other outcome
	// (see Conflict). dispatchRPC sets it for a middleware's refusal, pkg/rpc's
	// registryShim for a Func's, and a handler building its own response sets
	// it; dispatchRPC also sets it on a failed response an After hook answered
	// such a conflict with (keepRefusalKind). Outcome hands it on as the
	// failure when Denied is unset: RPCServer.executeLocal stamps it on the
	// wire response (dispatch.StampConflict), and node's local dispatcher and
	// dispatch.LocalCaller return it, so an HTTP bridge answers it 409
	// whichever of them carried it. It is its own field beside Denied because a
	// response carries one kind and Outcome hands on the one that is set.
	Conflict error `json:"-"`

	// Coded is the handler's coded refusal behind a failed response, an error
	// carrying a scope.Coded whose text is Error, and nil for every other
	// outcome (see CodedRefusal). pkg/rpc's registryShim sets it for a Func's.
	// Outcome hands it on as the failure when Denied and Conflict are unset (an
	// error carrying a Coded and a kind is that kind's field already, the same
	// error): RPCServer.executeLocal stamps its Status and Code on the wire
	// response (dispatch.StampCoded), and node's local dispatcher and
	// dispatch.LocalCaller return it, so an HTTP bridge answers the handler's
	// own status and code whichever of them carried it.
	Coded error `json:"-"`
}

// Denial returns err when it is a refusal of the caller's authority (it wraps
// scope.ErrDenied), and nil otherwise: the value RPCResponse.Denied holds.
func Denial(err error) error {
	if errors.Is(err, scope.ErrDenied) {
		return err
	}
	return nil
}

// Conflict returns err when it is a conflict with the state a handler holds
// (it wraps scope.ErrConflict) and not also a refusal of the caller's
// authority (scope.ErrDenied), and nil otherwise: the value
// RPCResponse.Conflict holds. An error wrapping both is a denial (Denial), so
// a caller refused authority over a record is not told how its stored state
// stands. dispatchRPC reads a middleware's refusal with it, and
// dispatch.Conflict is this function, so every surface judges a conflict by
// one body.
func Conflict(err error) error {
	if errors.Is(err, scope.ErrConflict) && !errors.Is(err, scope.ErrDenied) {
		return err
	}
	return nil
}

// CodedRefusal returns err when it carries a handler's coded refusal (a
// scope.Coded), and nil otherwise: the value RPCResponse.Coded holds.
func CodedRefusal(err error) error {
	if _, ok := scope.CodedOf(err); ok {
		return err
	}
	return nil
}

// ErrNoResponse is the failure of a dispatch whose handler answered no
// response and no error. dispatchRPC answers it, wrapped and naming the
// handler, in place of that answer, and Outcome answers it for a result with
// neither, so no reader is handed nothing to read. It names neither kind of
// refusal. compose's reading of an RPC function (Runtime.composeInvoke in
// node) takes it as a function that ran with nothing to return; every caller
// expecting a payload hands it on as a failure.
var ErrNoResponse = errors.New("answered no response and no error")

// Outcome reads one dispatch result, the response and error that Dispatch,
// DispatchRPCWithAuth or a handler's ExecuteRPC returns, into what a caller
// hands on: the payload of a success, or the failure in its place. The error
// comes first when there is one, whatever response stands beside it; a result
// with no response is ErrNoResponse; a failed response is its Denied, else its
// Conflict, else its Coded, else an error of its Error text. A failure
// therefore wraps scope.ErrDenied or scope.ErrConflict exactly when the result
// named that kind, and carries a scope.Coded when the handler's refusal did,
// under the words the result carried.
//
// It is the one reading of a dispatch result: RPCServer.executeLocal stamps
// the failure it returns on the wire response, node's local dispatcher returns
// it, dispatch.LocalCaller returns it under its own prefix, compose's reading
// of an RPC function maps it to compose's result kinds, and dispatchRPC reads
// the handler's own refusal from it before the After hooks run. Each caller
// adds its own words around the failure and none reads the response itself,
// so a refusal reaches an HTTP bridge as the same 403 or 409, and a result
// with no response as the same failure, whichever of them carried it.
func Outcome(resp *RPCResponse, err error) ([]byte, error) {
	switch {
	case err != nil:
		return nil, err
	case resp == nil:
		return nil, ErrNoResponse
	case resp.Success:
		return resp.Payload, nil
	case resp.Denied != nil:
		return nil, resp.Denied
	case resp.Conflict != nil:
		return nil, resp.Conflict
	case resp.Coded != nil:
		return nil, resp.Coded
	}
	return nil, errors.New(resp.Error)
}

// namesKind reports whether err is a refusal of one of the two kinds a
// response carries: a refusal of the caller's authority (Denial) or a conflict
// with the state a handler holds (Conflict). keepRefusalKind and dispatchRPC's
// reading of the handler's own answer judge an answer by it.
func namesKind(err error) bool {
	return Denial(err) != nil || Conflict(err) != nil
}

// keepRefusalKind gives the answer a middleware's After chain gave over a
// refusal the kind of that refusal, when the answer is a failure naming
// neither kind. dispatchRPC calls it once the chain has run, on both of its
// paths: over a Before hook's refusal, where refusal is the hook's error and
// the answer is the rejection resp alone (dispatchRPC returns no error
// there), and over the handler's own answer, where refusal is the failure
// Outcome read from it when that names a kind, and the answer is the error
// the chain ended with (after) when there is one and resp otherwise.
//
// The kind is Denied or Conflict as after carries it, or else as refusal
// does. A failed resp naming neither is given it under resp's own text. An
// after naming neither is returned restated: an error of after's text that
// unwraps to the refusal and to after. Any other after is returned as it is.
// A resp that is a success or names a kind, and an answer over a refusal of
// neither kind, are left as the After answered.
//
// Without it an outer After rewriting the refusal's text drops its kind:
// RPCServer.executeLocal, node's local dispatcher and dispatch.LocalCaller
// read the result through Outcome, which takes the kind from the error
// dispatchRPC returns or, when it returns none, from Denied and Conflict
// alone, and would hand the refusal on as a handler failure that an HTTP
// bridge answers 400 rather than 403 or 409.
func keepRefusalKind(resp *RPCResponse, after, refusal error) error {
	cause, restate := after, false
	if !namesKind(cause) {
		cause, restate = refusal, after != nil
	}
	if !namesKind(cause) {
		return after
	}
	if resp != nil && !resp.Success && resp.Denied == nil && resp.Conflict == nil {
		if resp.Error == "" {
			resp.Error = cause.Error()
		}
		kept := &restatedRefusal{text: resp.Error, cause: cause}
		resp.Denied, resp.Conflict = Denial(kept), Conflict(kept)
	}
	if restate {
		return &restatedRefusal{text: after.Error(), cause: errors.Join(cause, after)}
	}
	return after
}

// restatedRefusal is a refusal carried under the text of the answer that
// restated it: a response's Error, as RPCResponse.Denied and
// RPCResponse.Conflict require, or the text of the error an After chain ended
// with. It unwraps to the refusal it restates, so Denial and Conflict judge
// it as they judge that refusal, and, when it restates an error, to that
// error as well, so a reader matching the After's own error still finds it.
// keepRefusalKind builds it.
type restatedRefusal struct {
	text  string
	cause error
}

func (e *restatedRefusal) Error() string { return e.text }
func (e *restatedRefusal) Unwrap() error { return e.cause }

// executionAuthRefusal is the AuthValidator's refusal of a call's execution auth
// as dispatchRPC reports it: its text is the failed response's Error, and it
// unwraps to scope.ErrDenied and to the validator's own error.
//
// It consumes the error ValidateExecutionAuth returns on the authenticated
// pipeline (DispatchRPCWithAuth). That pipeline's caller in this module, node's
// Runtime.composeInvoke, reads the response's Error alone; Denied is what a
// reader that hands the failed response on as an error returns, as
// RPCResponse.Denied states.
//
// It is a type of its own because the validators answer a refusal of the
// caller with a plain error: loom's securityctx default and the consumer's
// validator the runtime injects (RPCServer.SetAuthValidator) wrap no
// scope.ErrDenied, so Denial would drop the refusal and the response would
// read as a handler failure, which an HTTP bridge answers 400 where it answers
// the scope gate's refusal 403.
type executionAuthRefusal struct{ cause error }

func (e *executionAuthRefusal) Error() string { return "authorization failed: " + e.cause.Error() }

func (e *executionAuthRefusal) Unwrap() []error { return []error{scope.ErrDenied, e.cause} }

// Task represents an async task execution
type Task struct {
	ID          string                 `json:"id"`          // Task ID
	Handler     string                 `json:"handler"`     // "notify.sendEmail"
	Payload     []byte                 `json:"payload"`     // Proto-encoded operation data
	Priority    int                    `json:"priority"`    // 1-10
	Deadline    time.Time              `json:"deadline"`    // Must complete by
	Idempotency string                 `json:"idempotency"` // Dedup key
	Metadata    map[string]interface{} `json:"metadata"`    // Extra context
	CreatedAt   time.Time              `json:"createdAt"`   // When task was created
	SessionID   string                 `json:"sessionId"`   // Optional session identifier
	TraceID     string                 `json:"traceId"`     // Optional trace identifier
}

// TaskStatus represents task execution state
type TaskStatus string

const (
	TaskStatusPending   TaskStatus = "pending"
	TaskStatusRunning   TaskStatus = "running"
	TaskStatusCompleted TaskStatus = "completed"
	TaskStatusFailed    TaskStatus = "failed"
	TaskStatusTimeout   TaskStatus = "timeout"
	TaskStatusCanceled  TaskStatus = "canceled"
)

// TaskResult represents the outcome of task execution
type TaskResult struct {
	TaskID      string                 `json:"taskId"`
	Status      TaskStatus             `json:"status"`      // Completed, Failed, Timeout
	Payload     []byte                 `json:"payload"`     // Proto-encoded result data
	Error       string                 `json:"error"`       // Error if failed
	Duration    time.Duration          `json:"duration"`    // Actual execution time
	CompletedAt time.Time              `json:"completedAt"` // When task completed
	NodeID      string                 `json:"nodeId"`      // Which node executed
	Metadata    map[string]interface{} `json:"metadata"`    // Extra context
}

// ---------------------------------------------------------------------------
// Execution path selection
// ---------------------------------------------------------------------------

// ExecutionPath indicates how to execute a handler
type ExecutionPath int

const (
	ExecutionPathAuto ExecutionPath = iota // Auto-select based on context
	ExecutionPathRPC                       // Force direct RPC
	ExecutionPathTask                      // Force async task
)

// ExecutionContext contains routing information for handler execution
type ExecutionContext struct {
	Role       string        // "auth", "identity", "notify"
	Operation  string        // operation within the role, e.g. "login", "verify2fa"
	Priority   int           // 1-10, higher = more urgent
	Timeout    time.Duration // Max execution time
	Idempotent bool          // Can safely retry
	SessionID  string        // Optional session for auth
	TraceID    string        // Optional trace for observability
}

// Sentinel errors for dispatch
var (
	ErrHandlerNotFound = fmt.Errorf("handler not found")
	ErrUnsupportedMode = fmt.Errorf("handler does not support requested dispatch mode")
)

// ---------------------------------------------------------------------------
// HandlerRegistry
// ---------------------------------------------------------------------------

// HandlerRegistry manages all registered handlers and middleware.
// It accepts any HandlerMeta; each dispatch method type-asserts the entry to
// RPCHandler, TaskHandler or StreamHandler (a DualHandler serves both RPC and
// task dispatch).
//
// Concurrency: guarded by mu. Runtime role activation (node/role_activation.go)
// registers and unregisters handlers through registration scopes while
// dispatch is live, so every map access takes mu; reads take RLock.
type HandlerRegistry struct {
	mu                 sync.RWMutex
	handlers           map[string]*registrationEntry
	enabledRoles       map[string]bool
	roleMiddleware     map[string][]Middleware // per-role middleware
	globalMiddleware   []Middleware            // runs for all handlers
	policy             scope.PresencePolicy    // consumer-supplied scope evaluator (nil fails closed)
	authz              *scope.Policy           // judges a declared Requirement (nil fails such a handler closed)
	refusals           scope.RefusalRecorder   // the server's refusal recorder; validateScope calls it for every refusal (nil returns the refusal unrecorded)
	registrationScopes map[*registrationScopeToken]*registrationScopeState
	pendingHandlers    map[string]*registrationEntry
	nextScopeID        uint64
	scopeIDsExhausted  bool

	// held is set by HoldUntilReady and cleared by MarkReady. While it is set
	// every dispatch is refused with scope.ErrStarting before admission, scope,
	// middleware or handler run (refuseWhileHeld), node's RPCServer answers
	// every inbound request with that refusal, and node's local dispatcher
	// leaves in-process calls to the mesh. Atomic so the dispatch paths read it
	// without mu.
	held atomic.Bool
}

type registrationEntry struct {
	name      string
	meta      HandlerMeta
	admission TaskAdmission

	// infrastructure marks a handler of loom's own mesh layer
	// (RegisterInfrastructure): dispatched like any other and left out of
	// Catalogue, which is what this node advertises it serves.
	infrastructure bool
}

// registrationScopeToken must remain non-zero-sized. Go permits pointers to
// distinct zero-sized allocations to compare equal (and currently lowers
// them to runtime.zerobase), which would collapse simultaneous activation
// scopes into one map key. issuer + id also make issuance identity explicit
// and reject a token presented to a different registry before map lookup.
type registrationScopeToken struct {
	issuer *HandlerRegistry
	id     uint64
}

type registrationScopeState struct {
	role       string
	admission  TaskAdmission
	open       bool
	published  bool
	registered []RegistrationHandle
}

// RegistrationHandle is an immutable identity for one exact successful
// registration. Its fields are deliberately private: only the issuing
// registry can compare and remove the represented entry.
type RegistrationHandle struct {
	registry *HandlerRegistry
	entry    *registrationEntry
}

// Valid reports whether the handle names an issued registration.
func (h RegistrationHandle) Valid() bool {
	return h.registry != nil && h.entry != nil
}

// TaskAdmission is a generation-bound execution lease captured with a
// [ResolvedHandler]. Acquire returns a release function when the exact
// generation is still accepting work. A closed generation returns ok=false,
// even if a replacement handler with the same name has since been registered.
//
// Runtime role activation installs this seam so role resources cannot be
// released while a task admitted against that activation generation is still
// executing. Registries without a capture hook preserve their standalone
// behaviour.
type TaskAdmission interface {
	Acquire() (release func(), ok bool)
}

// NewHandlerRegistry creates a new handler registry
func NewHandlerRegistry() *HandlerRegistry {
	return &HandlerRegistry{
		handlers:           make(map[string]*registrationEntry),
		enabledRoles:       make(map[string]bool),
		roleMiddleware:     make(map[string][]Middleware),
		registrationScopes: make(map[*registrationScopeToken]*registrationScopeState),
		pendingHandlers:    make(map[string]*registrationEntry),
	}
}

// HoldUntilReady holds the registry: until MarkReady every dispatch, resolved
// or not, is refused with an error wrapping scope.ErrStarting and no handler,
// middleware or scope check runs. node.Initialize holds the registry it builds
// when node.Config.HoldUntilReady is set, which the endpoint spine sets so a
// peer that dials the node while the endpoint is still composing is told to
// retry instead of reaching a handler whose policies are not yet installed.
func (r *HandlerRegistry) HoldUntilReady() {
	r.held.Store(true)
}

// MarkReady releases HoldUntilReady: dispatch proceeds from the next call on.
// The endpoint spine calls it once, after every route, feature set and
// infrastructure route is registered and the node's catalogue is exported and
// published.
func (r *HandlerRegistry) MarkReady() {
	r.held.Store(false)
}

// Ready reports whether the registry dispatches: false from HoldUntilReady
// until MarkReady. node's RPCServer reads it before anything else in a request
// and node's local dispatcher before it claims an in-process call.
func (r *HandlerRegistry) Ready() bool {
	return !r.held.Load()
}

// refuseWhileHeld is the hold's one refusal: nil when the registry
// dispatches, and otherwise an error wrapping scope.ErrStarting that names the
// operation. Every dispatch entry point calls it first.
func (r *HandlerRegistry) refuseWhileHeld(name string) error {
	if r == nil || !r.held.Load() {
		return nil
	}
	err := fmt.Errorf("%w: %s", scope.ErrStarting, name)
	noteRefusal(name, "held", err)
	return err
}

// noteRefusal logs a call refused before or instead of its handler through
// mesh.node.handler. Its parameters are typed, so a dispatch passes nothing
// that allocates while the namespace is off.
func noteRefusal(handler, stage string, err error) {
	if dbgNodeHandler.Enabled() {
		dbgNodeHandler.Printf("call to %q refused (%s): %v", handler, stage, err)
	}
}

// UseForRole registers middleware that runs for all handlers of a given role.
func (r *HandlerRegistry) UseForRole(role string, mw Middleware) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.roleMiddleware[role] = append(r.roleMiddleware[role], mw)
}

// Use registers global middleware that runs for all handlers.
func (r *HandlerRegistry) Use(mw Middleware) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.globalMiddleware = append(r.globalMiddleware, mw)
}

// SetPresencePolicy configures the consumer-supplied evaluator that decides,
// for every declared scope other than ScopeNone, whether the
// server-established identity satisfies it. loom carries the opaque scope tag
// and identity but interprets neither. A nil policy fails closed:
// validateScope denies every non-None handler when no policy is set.
// Each endpoint should install its policy at init, e.g.
// registry.SetPresencePolicy(myPolicy).
func (r *HandlerRegistry) SetPresencePolicy(p scope.PresencePolicy) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.policy = p
}

// presencePolicy returns the configured scope evaluator (or nil). A nil policy
// fails closed at validateScope for every non-None handler.
func (r *HandlerRegistry) presencePolicy() scope.PresencePolicy {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.policy
}

// PresencePolicy returns the configured scope evaluator (or nil), letting an
// out-of-package composition root confirm SetPresencePolicy seeded this mesh
// registry. It reads the same field validateScope consults, so a nil
// return proves that path still fails closed. Mirrors rpc.Registry.PresencePolicy.
func (r *HandlerRegistry) PresencePolicy() scope.PresencePolicy {
	return r.presencePolicy()
}

// SetRefusalRecorder registers the recorder validateScope calls for every call
// it refuses, before the refusal returns: the mesh's RPC, task and stream
// paths all judge through it. library endpoint registers the audit host's
// recorder here and on the HTTP rpc.Registry. Mirrors
// rpc.Registry.SetRefusalRecorder.
func (r *HandlerRegistry) SetRefusalRecorder(rec scope.RefusalRecorder) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refusals = rec
}

// RefusalRecorder returns the registered refusal recorder (or nil).
func (r *HandlerRegistry) RefusalRecorder() scope.RefusalRecorder {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.refusals
}

// SetAuthzPolicy configures the policy that judges a handler's declared
// Requirement (see RequirementDeclarer). It holds the consumer's capability
// authorizer; loom never imports one. With no policy set, every handler that
// declares a Requirement is denied. Mirrors rpc.Registry.SetAuthzPolicy.
func (r *HandlerRegistry) SetAuthzPolicy(p *scope.Policy) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.authz = p
}

// authzPolicy returns the configured Requirement policy (or nil, which fails
// every Requirement-declaring handler closed at validateScope).
func (r *HandlerRegistry) authzPolicy() *scope.Policy {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.authz
}

// AuthzPolicy returns the configured Requirement policy (or nil), letting a
// composition root confirm SetAuthzPolicy seeded this mesh registry.
func (r *HandlerRegistry) AuthzPolicy() *scope.Policy {
	return r.authzPolicy()
}

// GetMiddleware returns global middleware followed by role-specific middleware.
func (r *HandlerRegistry) GetMiddleware(role string) []Middleware {
	r.mu.RLock()
	defer r.mu.RUnlock()
	total := len(r.globalMiddleware) + len(r.roleMiddleware[role])
	if total == 0 {
		return nil
	}
	result := make([]Middleware, 0, total)
	result = append(result, r.globalMiddleware...)
	result = append(result, r.roleMiddleware[role]...)
	return result
}

// SetEnabledRoles configures which roles this node can execute
func (r *HandlerRegistry) SetEnabledRoles(roles []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.enabledRoles = make(map[string]bool)
	for _, role := range roles {
		r.enabledRoles[role] = true
	}
}

// IsRoleEnabled checks if a role is enabled on this node
func (r *HandlerRegistry) IsRoleEnabled(role string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.enabledRoles[role]
}

// ---------------------------------------------------------------------------
// Registration
// ---------------------------------------------------------------------------

// RegisterRPC registers a synchronous RPC handler.
func (r *HandlerRegistry) RegisterRPC(h RPCHandler) error {
	_, err := r.registerMeta(ports.RegistrationScope{}, h)
	return err
}

// RegisterTask registers an asynchronous task handler.
func (r *HandlerRegistry) RegisterTask(h TaskHandler) error {
	_, err := r.registerMeta(ports.RegistrationScope{}, h)
	return err
}

// RegisterStream registers a streaming handler.
func (r *HandlerRegistry) RegisterStream(h StreamHandler) error {
	_, err := r.registerMeta(ports.RegistrationScope{}, h)
	return err
}

// RegisterHandler registers any handler that implements HandlerMeta.
// The handler must also implement RPCHandler, TaskHandler, or both.
func (r *HandlerRegistry) RegisterHandler(h HandlerMeta) error {
	_, err := r.registerMeta(ports.RegistrationScope{}, h)
	return err
}

// RegisterRPCScoped registers an RPC handler as causally owned by scope.
func (r *HandlerRegistry) RegisterRPCScoped(
	registrationScope ports.RegistrationScope,
	h RPCHandler,
) (RegistrationHandle, error) {
	return r.registerMeta(registrationScope, h)
}

// RegisterTaskScoped registers a task handler as causally owned by scope.
func (r *HandlerRegistry) RegisterTaskScoped(
	registrationScope ports.RegistrationScope,
	h TaskHandler,
) (RegistrationHandle, error) {
	return r.registerMeta(registrationScope, h)
}

// RegisterStreamScoped registers a stream handler as causally owned by scope.
func (r *HandlerRegistry) RegisterStreamScoped(
	registrationScope ports.RegistrationScope,
	h StreamHandler,
) (RegistrationHandle, error) {
	return r.registerMeta(registrationScope, h)
}

// RegisterHandlerScoped registers generic handler metadata as causally owned
// by scope.
func (r *HandlerRegistry) RegisterHandlerScoped(
	registrationScope ports.RegistrationScope,
	h HandlerMeta,
) (RegistrationHandle, error) {
	return r.registerMeta(registrationScope, h)
}

// RegisterInfrastructure registers a handler of loom's own mesh layer, which
// every node answers whatever endpoint it runs (node.Initialize registers ping,
// status and hole punching through it). It is dispatched like any other
// handler, the hold included, and left out of Catalogue, so a node's
// publication lists only the operations its endpoint serves.
func (r *HandlerRegistry) RegisterInfrastructure(h HandlerMeta) error {
	_, err := r.registerEntry(ports.RegistrationScope{}, h, true)
	return err
}

func (r *HandlerRegistry) registerMeta(
	registrationScope ports.RegistrationScope,
	h HandlerMeta,
) (RegistrationHandle, error) {
	return r.registerEntry(registrationScope, h, false)
}

func (r *HandlerRegistry) registerEntry(
	registrationScope ports.RegistrationScope,
	h HandlerMeta,
	infrastructure bool,
) (RegistrationHandle, error) {
	if h == nil {
		return RegistrationHandle{}, fmt.Errorf("handler cannot be nil")
	}

	name := h.Name()
	if name == "" {
		return RegistrationHandle{}, fmt.Errorf("handler name cannot be empty")
	}
	if declared := h.Scope(); !scope.IsDeclared(declared) {
		return RegistrationHandle{}, fmt.Errorf("handler %s has a non-declarable scope %q: declare a concrete scope tag (the ScopeUnset zero value and the ScopeUnknown proto-decay sentinel are refused)", name, declared)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	var admission TaskAdmission
	var state *registrationScopeState
	if token := registrationScopeTokenOf(registrationScope); token != nil {
		state = r.registrationScopes[token]
		if state == nil || !state.open {
			return RegistrationHandle{}, fmt.Errorf("handler %s: registration scope is closed or invalid", name)
		}
		if h.Role() != state.role {
			return RegistrationHandle{}, fmt.Errorf(
				"handler %s role %q does not match registration scope role %q",
				name,
				h.Role(),
				state.role,
			)
		}
		admission = state.admission
	} else if registrationScope.Token() != nil {
		return RegistrationHandle{}, fmt.Errorf("handler %s: registration scope is invalid", name)
	}
	if _, exists := r.handlers[name]; exists {
		return RegistrationHandle{}, fmt.Errorf("handler %s already registered", name)
	}
	if _, exists := r.pendingHandlers[name]; exists {
		return RegistrationHandle{}, fmt.Errorf(
			"handler %s is reserved by a pending role activation",
			name,
		)
	}

	entry := &registrationEntry{
		name:           name,
		meta:           h,
		admission:      admission,
		infrastructure: infrastructure,
	}
	handle := RegistrationHandle{registry: r, entry: entry}
	if state != nil {
		state.registered = append(state.registered, handle)
	}
	if state != nil && !state.published {
		// Registration performed by an activator is causally owned immediately
		// but is not a local-routing fact until that exact activation succeeds.
		// Reserving the name prevents a concurrent registration from stealing
		// the publication slot without exposing it through Resolve/GetMeta.
		r.pendingHandlers[name] = entry
	} else {
		r.handlers[name] = entry
	}
	return handle, nil
}

// Unregister removes the published handler registered under name, whichever
// registration that is, and reports whether one existed; a pending
// registration is untouched. Role teardown (node/role_activation.go) calls
// UnregisterExact instead, which cannot remove a same-name replacement.
func (r *HandlerRegistry) Unregister(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.handlers[name]; !ok {
		return false
	}
	delete(r.handlers, name)
	return true
}

// UnregisterExact removes only the exact entry represented by handle. A
// same-name replacement or a handle issued by another registry is untouched.
func (r *HandlerRegistry) UnregisterExact(handle RegistrationHandle) bool {
	if handle.registry != r || handle.entry == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	current := r.handlers[handle.entry.name]
	if current == handle.entry {
		delete(r.handlers, handle.entry.name)
		return true
	}
	pending := r.pendingHandlers[handle.entry.name]
	if pending == handle.entry {
		delete(r.pendingHandlers, handle.entry.name)
		return true
	}
	return false
}

// OpenRegistrationScope creates a causal attribution scope for one exact role
// activation generation.
func (r *HandlerRegistry) OpenRegistrationScope(
	role string,
	admission TaskAdmission,
) (ports.RegistrationScope, error) {
	if role == "" || admission == nil {
		return ports.RegistrationScope{}, fmt.Errorf("registration scope requires role and admission")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.scopeIDsExhausted || r.nextScopeID == ^uint64(0) {
		r.scopeIDsExhausted = true
		return ports.RegistrationScope{}, fmt.Errorf("registration scope identity exhausted")
	}
	r.nextScopeID++
	token := &registrationScopeToken{
		issuer: r,
		id:     r.nextScopeID,
	}
	r.registrationScopes[token] = &registrationScopeState{
		role:      role,
		admission: admission,
		open:      true,
	}
	return ports.NewRegistrationScope(token), nil
}

// PublishRegistrationScope atomically makes every still-owned registration in
// a pending activation scope visible to lookup and local dispatch. The scope's
// names are reserved from registration time, so publication cannot overwrite a
// live neighbour. Registrations added after publication are visible
// immediately and remain owned by the same exact scope.
func (r *HandlerRegistry) PublishRegistrationScope(
	registrationScope ports.RegistrationScope,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	token := registrationScopeTokenOf(registrationScope)
	if token == nil || token.issuer != r {
		return fmt.Errorf("registration scope is invalid")
	}
	state := r.registrationScopes[token]
	if state == nil || !state.open {
		return fmt.Errorf("registration scope is closed or invalid")
	}
	if state.published {
		return nil
	}

	for _, handle := range state.registered {
		entry := handle.entry
		if entry == nil || r.pendingHandlers[entry.name] != entry {
			// Exact unregister before publication is a valid withdrawal. Do
			// not resurrect it from the attribution history.
			continue
		}
		if _, exists := r.handlers[entry.name]; exists {
			return fmt.Errorf(
				"handler %s became registered before scope publication",
				entry.name,
			)
		}
	}
	for _, handle := range state.registered {
		entry := handle.entry
		if entry == nil || r.pendingHandlers[entry.name] != entry {
			continue
		}
		delete(r.pendingHandlers, entry.name)
		r.handlers[entry.name] = entry
	}
	state.published = true
	return nil
}

// SealRegistrationScope prevents further causal registrations and returns an
// immutable snapshot of every exact registration already owned by it.
func (r *HandlerRegistry) SealRegistrationScope(
	registrationScope ports.RegistrationScope,
) ([]RegistrationHandle, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	token := registrationScopeTokenOf(registrationScope)
	if token == nil || token.issuer != r {
		return nil, false
	}
	state := r.registrationScopes[token]
	if state == nil {
		return nil, false
	}
	state.open = false
	return append([]RegistrationHandle(nil), state.registered...), true
}

// ReopenRegistrationScope re-enables a previously sealed live scope.
func (r *HandlerRegistry) ReopenRegistrationScope(
	registrationScope ports.RegistrationScope,
) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	token := registrationScopeTokenOf(registrationScope)
	if token == nil || token.issuer != r {
		return false
	}
	state := r.registrationScopes[token]
	if state == nil {
		return false
	}
	state.open = true
	return true
}

// CloseRegistrationScope atomically seals and retires a scope, returning the
// exact registrations it owned. Later scoped registration fails closed.
func (r *HandlerRegistry) CloseRegistrationScope(
	registrationScope ports.RegistrationScope,
) ([]RegistrationHandle, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	token := registrationScopeTokenOf(registrationScope)
	if token == nil || token.issuer != r {
		return nil, false
	}
	state := r.registrationScopes[token]
	if state == nil {
		return nil, false
	}
	state.open = false
	if !state.published {
		// An unpublished scope has no public registrations to preserve. Release
		// all exact reservations atomically with retirement so a failed
		// activation cannot strand names even if its caller ignores the
		// returned attribution snapshot.
		for _, handle := range state.registered {
			entry := handle.entry
			if entry != nil && r.pendingHandlers[entry.name] == entry {
				delete(r.pendingHandlers, entry.name)
			}
		}
	}
	delete(r.registrationScopes, token)
	return append([]RegistrationHandle(nil), state.registered...), true
}

func registrationScopeTokenOf(registrationScope ports.RegistrationScope) *registrationScopeToken {
	token, _ := registrationScope.Token().(*registrationScopeToken)
	return token
}

// ---------------------------------------------------------------------------
// Lookup
// ---------------------------------------------------------------------------

// ResolvedHandler is an immutable handler-registration snapshot. It keeps
// asynchronous dispatch bound to the exact handler that was classified,
// even if role teardown unregisters it and a replacement with the same name
// is installed before the goroutine starts.
//
// The zero value is invalid. Obtain snapshots through
// [HandlerRegistry.Resolve].
type ResolvedHandler struct {
	registry  *HandlerRegistry
	name      string
	meta      HandlerMeta
	admission TaskAdmission
}

// Resolve captures the handler currently registered under name.
func (r *HandlerRegistry) Resolve(name string) (ResolvedHandler, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	entry, ok := r.handlers[name]
	if !ok {
		return ResolvedHandler{}, false
	}
	return ResolvedHandler{
		registry:  r,
		name:      name,
		meta:      entry.meta,
		admission: entry.admission,
	}, true
}

// Meta returns the exact handler metadata captured by Resolve.
func (h ResolvedHandler) Meta() HandlerMeta {
	return h.meta
}

func (h ResolvedHandler) acquireAdmission() (func(), bool) {
	if h.admission == nil {
		return func() {}, true
	}
	release, ok := h.admission.Acquire()
	if !ok {
		return nil, false
	}
	if release == nil {
		release = func() {}
	}
	return release, true
}

// GetMeta retrieves a handler by name as HandlerMeta.
func (r *HandlerRegistry) GetMeta(name string) (HandlerMeta, bool) {
	resolved, ok := r.Resolve(name)
	if !ok {
		return nil, false
	}
	return resolved.Meta(), true
}

// GetByRoleMeta retrieves all handlers for a specific role as HandlerMeta.
func (r *HandlerRegistry) GetByRoleMeta(role string) []HandlerMeta {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var result []HandlerMeta
	for _, entry := range r.handlers {
		if entry.meta.Role() == role {
			result = append(result, entry.meta)
		}
	}
	return result
}

// AllHandlers returns all registered handlers as HandlerMeta.
func (r *HandlerRegistry) AllHandlers() []HandlerMeta {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make([]HandlerMeta, 0, len(r.handlers))
	for _, entry := range r.handlers {
		result = append(result, entry.meta)
	}
	return result
}

// Catalogue returns the handlers this node advertises it serves, sorted by
// name: every published registration (a pending role activation's are not yet
// published) except loom's own mesh handlers (RegisterInfrastructure). node's
// publication (Runtime.PublishRPCHandlersToLAD) snapshots it into the peer
// record, so what a node advertises is what this registry dispatches.
func (r *HandlerRegistry) Catalogue() []HandlerMeta {
	r.mu.RLock()
	result := make([]HandlerMeta, 0, len(r.handlers))
	for _, entry := range r.handlers {
		if entry.infrastructure {
			continue
		}
		result = append(result, entry.meta)
	}
	r.mu.RUnlock()
	sort.Slice(result, func(i, j int) bool { return result[i].Name() < result[j].Name() })
	return result
}

// Handlers is an alias for AllHandlers (used by node runtime).
func (r *HandlerRegistry) Handlers() []HandlerMeta {
	return r.AllHandlers()
}

// List returns all registered handler names
func (r *HandlerRegistry) List() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.handlers))
	for name := range r.handlers {
		names = append(names, name)
	}
	return names
}

// Count returns the number of registered handlers
func (r *HandlerRegistry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.handlers)
}

// ---------------------------------------------------------------------------
// Dispatch — executes a handler with middleware
// ---------------------------------------------------------------------------

// validateScope is the mesh's check point: judgeScope, and for a refusal the
// registered refusal recorder called with ctx, the caller and the permission h
// asks before the refusal returns (scope.RecordRefusal). A refusal the recorder
// could not record returns joined with scope.ErrRefusalUnrecorded, which Denial
// still reads as the denial it is.
func (r *HandlerRegistry) validateScope(ctx context.Context, h HandlerMeta) error {
	err := r.judgeScope(ctx, h)
	if err == nil {
		return nil
	}
	noteRefusal(h.Name(), "scope", err)
	refusal := scope.Refusal{
		Operation: h.Name(),
		Caller:    scope.AuthenticatedIdentityFromContext(ctx),
		Scope:     h.Scope(),
	}
	if rd, ok := h.(RequirementDeclarer); ok {
		refusal.Requirement = rd.Requirement()
	}
	return scope.RecordRefusal(ctx, r.RefusalRecorder(), refusal, err)
}

// judgeScope checks that the trusted typed context satisfies the
// handler's declared Requirement or, when it declares none, its scope tag.
// RPCRequest.Context and task Metadata are deliberately ignored here: both are
// mutable request data and cannot establish any identity axis or the subject.
func (r *HandlerRegistry) judgeScope(ctx context.Context, h HandlerMeta) error {
	identity := scope.AuthenticatedIdentityFromContext(ctx)

	// A declared Requirement is judged only by the registry's authorization
	// policy, through the function pkg/rpc EnforceScope also calls, so the mesh
	// and HTTP registries admit the same principals; the scope tag is not
	// consulted. An open requirement admits without the transport check below.
	if rd, ok := h.(RequirementDeclarer); ok {
		if req := rd.Requirement(); req != nil {
			if ok, reason := scope.AuthorizeRequirement(ctx, *req, r.authzPolicy()); !ok {
				return fmt.Errorf("%w: handler %s %s", scope.ErrDenied, h.Name(), reason)
			}
			if req.Kind == scope.ArmOpen {
				return nil
			}
			return reconcileTransportPartition(ctx, identity, h.Name())
		}
	}

	declared := h.Scope()
	if declared == scope.ScopeNone {
		// Explicit opt-out — the one tag loom admits without a policy.
		return nil
	}
	if declared == scope.ScopeUnset {
		return fmt.Errorf("%w: handler %s has an undeclared scope (ScopeUnset) — declare a scope explicitly", scope.ErrDenied, h.Name())
	}

	// loom delegates ALL scope semantics to the consumer-supplied policy. A
	// nil policy fails CLOSED: without an evaluator loom cannot judge presence
	// for a handler that opted into enforcement, and the failure mode of this
	// core is a silent fail-OPEN. This also rejects ScopeUnknown (not a
	// declarable tag) via the policy, which must report it unsatisfied.
	policy := r.presencePolicy()
	if policy == nil {
		return fmt.Errorf("%w: handler %s requires a presence policy but none is configured", scope.ErrDenied, h.Name())
	}
	if ok, reason := policy.CheckPresence(declared, identity); !ok {
		return fmt.Errorf("%w: handler %s denied by presence policy: %s", scope.ErrDenied, h.Name(), reason)
	}

	return reconcileTransportPartition(ctx, identity, h.Name())
}

// reconcileTransportPartition denies a session that arrived on a
// partition-bound transport (dedicated, or shared via the preamble) carrying an
// identity pinned to a different partition. A session bound to no partition
// ("") has nothing to compare and is not denied here; every other value is a
// partition and is compared, whatever it is called. It does not interpret any
// scope tag or requirement; it compares the transport binding that
// WithTransportPartition established against the identity's pinned axis, both
// resolved server-side from the same value.
func reconcileTransportPartition(ctx context.Context, identity scope.AuthenticatedIdentity, handler string) error {
	partitionID := identity.Scope(scope.AxisTransportPinned)
	transportPartition := TransportPartitionFromContext(ctx)
	if transportPartition != "" && partitionID != "" {
		if transportPartition != partitionID {
			return fmt.Errorf("%w: transport/authenticated partition mismatch: transport=%q identity=%q for handler %s",
				scope.ErrDenied,
				transportPartition, partitionID, handler)
		}
	}
	return nil
}

// rpcContextKey is the context key injectRPCContext stores the request's RPC
// context map under; a type of this package's own keeps a value another
// package stores under any key from being read as that map.
type rpcContextKey struct{}

// extractContextMap extracts the RPCRequest context map injectRPCContext stored
// in ctx.
func extractContextMap(ctx context.Context) map[string]interface{} {
	if m, ok := ctx.Value(rpcContextKey{}).(map[string]interface{}); ok {
		return m
	}
	return nil
}

// injectRPCContext merges mutable request hints into the Go context for
// middleware and application handlers. validateScope deliberately ignores
// this map and consumes only scope.AuthenticatedIdentity.
// If reqCtx is nil or empty, returns ctx unchanged.
func injectRPCContext(ctx context.Context, reqCtx map[string]interface{}) context.Context {
	if len(reqCtx) == 0 {
		return ctx
	}
	// Merge with any RPC context map already stored in ctx
	existing := extractContextMap(ctx)
	merged := make(map[string]interface{}, len(reqCtx)+len(existing))
	for k, v := range existing {
		merged[k] = v
	}
	for k, v := range reqCtx {
		merged[k] = v
	}
	return context.WithValue(ctx, rpcContextKey{}, merged)
}

// Dispatch looks up a handler by name and executes it as an RPC, running
// the middleware chain (global + role-scoped) around the handler call.
// Returns ErrHandlerNotFound if no handler is registered for the name.
// Returns ErrUnsupportedMode if the handler doesn't implement RPCHandler.
//
// Dispatch runs validateScope, the middleware and the handler, but not the
// AuthValidator's ValidateExecutionAuth check. Its callers are
// RPCServer.executeLocal (reached from RPCServer.handleRequest), the node's
// local dispatch adapter (node/rpc_local_dispatch.go) and
// dispatch.LocalCaller, each reading the result through Outcome. It never
// returns no response and no error together: a handler that answers nothing
// is answered with ErrNoResponse. An entry point that
// must judge the caller's authentication type and required scopes calls
// [HandlerRegistry.DispatchRPCWithAuth], which runs that check first.
func (r *HandlerRegistry) Dispatch(ctx context.Context, req *RPCRequest) (*RPCResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("RPC request is nil")
	}
	if err := r.refuseWhileHeld(req.Handler); err != nil {
		return nil, err
	}
	resolved, ok := r.Resolve(req.Handler)
	if !ok {
		noteRefusal(req.Handler, "not found", ErrHandlerNotFound)
		return nil, ErrHandlerNotFound
	}
	return resolved.dispatchRPC(ctx, req, nil, false)
}

// DispatchRPCWithAuth resolves and executes an RPC through the authenticated
// pipeline:
//
//	auth → partition scope → middleware Before → RPCHandler → middleware After
//
// A nil validator uses the fail-closed loom-local validator. A composition
// root passes the validator it injects, so its private context keys, allowed
// authentication types and required scopes are interpreted by that validator
// rather than by loom.
func (r *HandlerRegistry) DispatchRPCWithAuth(
	ctx context.Context,
	req *RPCRequest,
	auth ports.AuthValidator,
) (*RPCResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("RPC request is nil")
	}
	if err := r.refuseWhileHeld(req.Handler); err != nil {
		return nil, err
	}
	resolved, ok := r.Resolve(req.Handler)
	if !ok {
		noteRefusal(req.Handler, "not found", ErrHandlerNotFound)
		return nil, ErrHandlerNotFound
	}
	return resolved.DispatchRPCWithAuth(ctx, req, auth)
}

// DispatchRPCWithAuth executes an RPC against the exact registration captured
// by Resolve. A same-name replacement cannot steal an already-classified
// call, and the exact activation generation remains leased across
// authorization, middleware, and handler execution.
func (h ResolvedHandler) DispatchRPCWithAuth(
	ctx context.Context,
	req *RPCRequest,
	auth ports.AuthValidator,
) (*RPCResponse, error) {
	return h.dispatchRPC(ctx, req, auth, true)
}

func (h ResolvedHandler) dispatchRPC(
	ctx context.Context,
	req *RPCRequest,
	auth ports.AuthValidator,
	validateAuth bool,
) (*RPCResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("RPC request is nil")
	}
	if h.registry == nil || h.meta == nil {
		return nil, ErrHandlerNotFound
	}
	if err := h.registry.refuseWhileHeld(h.name); err != nil {
		return nil, err
	}
	if req.Handler != h.name {
		return nil, fmt.Errorf(
			"resolved handler %q does not match RPC handler %q",
			h.name,
			req.Handler,
		)
	}
	rpc, ok := h.meta.(RPCHandler)
	if !ok {
		return nil, ErrUnsupportedMode
	}

	releaseAdmission, admitted := h.acquireAdmission()
	if !admitted {
		return &RPCResponse{
			Success: false,
			Error:   "handler activation generation is not accepting RPC calls",
		}, nil
	}
	defer releaseAdmission()

	// Surface RPCRequest.Context to middleware and application handlers.
	// validateScope does not consume this mutable request map.
	ctx = injectRPCContext(ctx, req.Context)

	// Propagate e2e trace ID — the LocalCaller (in-process dispatch) and
	// any other caller that stamps req.TraceID expect the handler chain
	// to expose it via trace.FromContext. RPCServer.handleRequest in
	// node/rpc.go does the same lift for a request received over the mesh.
	if req.TraceID != "" {
		ctx = trace.WithID(ctx, req.TraceID)
	}

	if validateAuth {
		if auth == nil {
			auth = securityctx.Default()
		}
		if err := auth.ValidateExecutionAuth(ctx, h.meta); err != nil {
			noteRefusal(h.name, "authorization", err)
			refused := &executionAuthRefusal{cause: err}
			return &RPCResponse{
				Success: false,
				Error:   refused.Error(),
				Denied:  refused,
			}, nil
		}
	}

	// Partition scope enforcement: validateScope judges the declared
	// Requirement or presence tier against the authenticated identity.
	if err := h.registry.validateScope(ctx, h.meta); err != nil {
		denied := fmt.Errorf("scope denied: %w", err)
		return &RPCResponse{
			Success: false,
			Error:   denied.Error(),
			Denied:  Denial(denied),
		}, nil
	}

	// Run middleware Before hooks
	middleware := h.registry.GetMiddleware(h.meta.Role())
	var err error
	for idx, mw := range middleware {
		ctx, err = mw.Before(ctx, h.meta.Name(), req)
		if err != nil {
			// A later Before rejected the request. Run After (reverse
			// order) for the middlewares whose Before already completed so any
			// resource they acquired in Before (span, semaphore, tx, counter) is
			// released; returning straight away would leak them.
			noteRefusal(h.name, "middleware", err)
			rejection := &RPCResponse{Success: false, Error: err.Error(), Denied: Denial(err), Conflict: Conflict(err)}
			rr, re := rejection, err
			for i := idx - 1; i >= 0; i-- {
				rr, re = middleware[i].After(ctx, h.meta.Name(), rr, re)
			}
			if rr != nil {
				rejection = rr
			}
			// The rejection alone answers a Before refusal, so the error
			// keepRefusalKind returns is not handed on.
			_ = keepRefusalKind(rejection, re, err)
			return rejection, nil
		}
	}

	// Dispatch based on interface
	resp, err := rpc.ExecuteRPC(ctx, req)
	if resp == nil && err == nil {
		// A handler answering nothing has given its caller nothing to hand
		// on: the After hooks and every reader of the result see this failure
		// in its place, so dispatchRPC never returns no response and no error.
		err = fmt.Errorf("%s %w", h.name, ErrNoResponse)
	}

	// The handler's own refusal of a kind, read as every reader of the result
	// reads it (Outcome) before an After hook can answer it with a failure of
	// its own, and the answer it was read from.
	var refusal error
	if _, failure := Outcome(resp, err); namesKind(failure) {
		refusal = failure
	}
	answered, answeredErr := resp, err

	// Run middleware After hooks (reverse order)
	for i := len(middleware) - 1; i >= 0; i-- {
		resp, err = middleware[i].After(ctx, h.meta.Name(), resp, err)
	}

	// A chain that answered no response and no error leaves the handler's
	// answer standing, whatever it was, as a Before refusal's rejection stands
	// above when the chain answers no response; a failure it did answer over a
	// refusal keeps the refusal's kind.
	if resp == nil && err == nil {
		resp, err = answered, answeredErr
	}
	if refusal != nil {
		err = keepRefusalKind(resp, err, refusal)
	}

	return resp, err
}

// DispatchTask looks up a handler by name and executes it through the complete
// task pipeline with the fail-closed loom-local auth validator
// (securityctx.Default). A composition root that injects its own validator
// calls [HandlerRegistry.DispatchTaskWithAuth] with it, so the check reads that
// validator's private context keys.
func (r *HandlerRegistry) DispatchTask(ctx context.Context, task *Task) (*TaskResult, error) {
	return r.DispatchTaskWithAuth(ctx, task, securityctx.Default())
}

// DispatchTaskWithAuth is the canonical task execution pipeline shared by
// compose dispatch and the asynchronous task executor:
//
//	auth → partition scope → middleware Before → TaskHandler → middleware After
//
// After hooks always unwind in reverse order for every Before hook that
// completed, including handler errors and later-Before rejection. A nil auth
// validator falls back to the fail-closed Pure-Loom validator.
func (r *HandlerRegistry) DispatchTaskWithAuth(
	ctx context.Context,
	task *Task,
	auth ports.AuthValidator,
) (*TaskResult, error) {
	if task == nil {
		return nil, fmt.Errorf("task is nil")
	}
	if err := r.refuseWhileHeld(task.Handler); err != nil {
		return nil, err
	}
	resolved, ok := r.Resolve(task.Handler)
	if !ok {
		return nil, ErrHandlerNotFound
	}
	return resolved.DispatchTaskWithAuth(ctx, task, auth)
}

// DispatchTaskWithAuth executes task through the canonical registry pipeline
// using the exact handler captured by Resolve. A task cannot be relabelled
// after resolution: its handler name must match the captured registration.
func (h ResolvedHandler) DispatchTaskWithAuth(
	ctx context.Context,
	task *Task,
	auth ports.AuthValidator,
) (*TaskResult, error) {
	if task == nil {
		return nil, fmt.Errorf("task is nil")
	}
	if h.registry == nil || h.meta == nil {
		return nil, ErrHandlerNotFound
	}
	if err := h.registry.refuseWhileHeld(h.name); err != nil {
		return nil, err
	}
	if task.Handler != h.name {
		return nil, fmt.Errorf(
			"resolved handler %q does not match task handler %q",
			h.name,
			task.Handler,
		)
	}

	th, ok := h.meta.(TaskHandler)
	if !ok {
		return nil, ErrUnsupportedMode
	}

	releaseAdmission, admitted := h.acquireAdmission()
	if !admitted {
		return &TaskResult{
			TaskID: task.ID,
			Status: TaskStatusFailed,
			Error:  "handler activation generation is not accepting tasks",
		}, nil
	}
	defer releaseAdmission()

	// Surface task metadata to middleware and application handlers.
	// validateScope does not consume this mutable task map.
	ctx = injectRPCContext(ctx, task.Metadata)

	if auth == nil {
		auth = securityctx.Default()
	}
	if err := auth.ValidateExecutionAuth(ctx, h.meta); err != nil {
		noteRefusal(h.name, "authorization", err)
		return &TaskResult{
			TaskID: task.ID,
			Status: TaskStatusFailed,
			Error:  fmt.Sprintf("authorization failed: %v", err),
		}, nil
	}

	// Partition scope enforcement: validateScope judges the declared
	// Requirement or presence tier against the authenticated identity.
	if err := h.registry.validateScope(ctx, h.meta); err != nil {
		return &TaskResult{
			TaskID: task.ID,
			Status: TaskStatusFailed,
			Error:  fmt.Sprintf("scope denied: %v", err),
		}, nil
	}

	// Run middleware Before hooks (convert task to RPCRequest for middleware)
	middleware := h.registry.GetMiddleware(h.meta.Role())
	var err error
	rpcReq := &RPCRequest{
		ID:      task.ID,
		Handler: task.Handler,
		Payload: task.Payload,
		Context: task.Metadata,
	}
	for idx, mw := range middleware {
		ctx, err = mw.Before(ctx, h.name, rpcReq)
		if err != nil {
			result := &TaskResult{
				TaskID: task.ID,
				Status: TaskStatusFailed,
				Error:  err.Error(),
			}
			result, _ = unwindTaskMiddleware(ctx, h.name, middleware[:idx], result, err)
			return result, nil
		}
	}

	result, err := th.ExecuteTask(ctx, task)
	if result == nil {
		result = &TaskResult{
			TaskID: task.ID,
			Status: TaskStatusFailed,
		}
	} else if result.TaskID == "" {
		result.TaskID = task.ID
	}
	return unwindTaskMiddleware(ctx, h.name, middleware, result, err)
}

func unwindTaskMiddleware(
	ctx context.Context,
	handlerName string,
	middleware []Middleware,
	result *TaskResult,
	handlerErr error,
) (*TaskResult, error) {
	if result == nil {
		result = &TaskResult{Status: TaskStatusFailed}
	}

	resp := &RPCResponse{
		ID:       result.TaskID,
		Success:  handlerErr == nil && result.Status == TaskStatusCompleted,
		Payload:  result.Payload,
		Error:    result.Error,
		Metadata: result.Metadata,
	}
	if handlerErr != nil && resp.Error == "" {
		resp.Error = handlerErr.Error()
	}

	err := handlerErr
	for i := len(middleware) - 1; i >= 0; i-- {
		resp, err = middleware[i].After(ctx, handlerName, resp, err)
	}

	if resp != nil {
		result.Payload = resp.Payload
		result.Metadata = resp.Metadata
		if !resp.Success {
			result.Status = TaskStatusFailed
			result.Error = resp.Error
		}
	}
	if err != nil && result.Error == "" {
		result.Status = TaskStatusFailed
		result.Error = err.Error()
	}
	return result, err
}

// DispatchStream looks up a handler by name and opens a stream, running
// the middleware chain around the stream lifecycle.
// Before() fires on stream open, After() fires on stream close.
// Returns ErrHandlerNotFound if no handler is registered for the name.
// Returns ErrUnsupportedMode if the handler doesn't implement StreamHandler.
func (r *HandlerRegistry) DispatchStream(ctx context.Context, handlerName string, stream MessageStream) error {
	if err := r.refuseWhileHeld(handlerName); err != nil {
		return err
	}
	resolved, ok := r.Resolve(handlerName)
	if !ok {
		noteRefusal(handlerName, "not found", ErrHandlerNotFound)
		return ErrHandlerNotFound
	}
	h := resolved.meta

	sh, ok := h.(StreamHandler)
	if !ok {
		return ErrUnsupportedMode
	}
	releaseAdmission, admitted := resolved.acquireAdmission()
	if !admitted {
		return fmt.Errorf("handler activation generation is not accepting streams")
	}
	defer releaseAdmission()

	// Partition scope enforcement: validateScope judges the declared
	// Requirement or presence tier against the authenticated identity.
	if err := r.validateScope(ctx, h); err != nil {
		return fmt.Errorf("scope denied: %w", err)
	}

	// Run middleware Before hooks
	middleware := r.GetMiddleware(h.Role())
	req := &RPCRequest{Handler: handlerName}
	var err error
	for _, mw := range middleware {
		ctx, err = mw.Before(ctx, h.Name(), req)
		if err != nil {
			return fmt.Errorf("middleware before: %w", err)
		}
	}

	// Execute stream handler
	streamErr := sh.HandleStream(ctx, stream)

	// Run middleware After hooks (reverse order)
	for i := len(middleware) - 1; i >= 0; i-- {
		_, _ = middleware[i].After(ctx, h.Name(), &RPCResponse{
			Success: streamErr == nil,
			Error:   errString(streamErr),
		}, streamErr)
	}

	return streamErr
}

// errString returns the error string or empty if nil.
func errString(err error) string {
	if err != nil {
		return err.Error()
	}
	return ""
}

// ---------------------------------------------------------------------------
// Execution path selection
// ---------------------------------------------------------------------------

// SelectExecutionPath determines whether to use RPC or Task based on context
func SelectExecutionPath(ctx ExecutionContext) ExecutionPath {
	// Fast Path (RPC) preferred for:
	// - Low-latency requirements (< 100ms)
	// - Synchronous operations (login, verify)
	// - High priority requests (7-10)
	if ctx.Priority >= 7 || ctx.Timeout < 100*time.Millisecond {
		return ExecutionPathRPC
	}

	// Robust Path (Task) preferred for:
	// - Async operations (email sending, batch jobs)
	// - Idempotent operations (can retry)
	// - Long-running workflows (> 5s)
	if ctx.Idempotent || ctx.Timeout > 5*time.Second {
		return ExecutionPathTask
	}

	// Default: Try RPC first, fallback to Task
	return ExecutionPathAuto
}

// ---------------------------------------------------------------------------
// Context helpers
// ---------------------------------------------------------------------------

// ── Transport-bound partition context ───────────────────────────────────────
// These helpers propagate the transport-resolved partition — the consumer-pinned
// opaque axis value established at the transport layer — through context.Context
// so validateScope reconciles the transport binding against the canonical
// typed identity. The value is an opaque partition identifier; loom attaches no
// class or level to it.

type transportPartitionCtxKey struct{}

// WithTransportPartition binds the transport-resolved partition onto ctx and sets
// the pinned-axis component of the canonical typed scope identity
// (scope.AxisTransportPinned). RPCServer.HandleIncomingSessionsForPartition
// (node/rpc.go) and the runtime's listener accept loop (node/runtime.go) call it
// for every accepted session, with the partition the session carries or, when
// it carries none, the listener's fallback: a dedicated listener's own
// partition, or "" on the shared preamble listener and the unpartitioned one.
//
// "" binds no partition and stamps no axis: scope.WithAuthenticatedScope
// refuses an empty value, so the identity is left with no axis and any identity
// or principal already on ctx is cleared rather than carried onto the session.
func WithTransportPartition(ctx context.Context, partition string) context.Context {
	ctx = context.WithValue(ctx, transportPartitionCtxKey{}, partition)
	return scope.WithAuthenticatedScope(ctx, scope.AxisTransportPinned, partition)
}

// TransportPartitionFromContext returns the partition WithTransportPartition
// bound onto ctx, or "" when nothing bound one (an in-process dispatch) or the
// session is bound to no partition. loom's readers treat "" alone as unbound:
// reconcileTransportPartition skips its comparison,
// RPCServer.handleRequest skips WithPartitionID and
// RPCServer.bindAuthenticatedPrincipal refuses a mesh principal. Any other
// value is a partition, whatever its name.
func TransportPartitionFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(transportPartitionCtxKey{}).(string); ok {
		return v
	}
	return ""
}

// GetRequestIDFromContext extracts request_id for tracing
func GetRequestIDFromContext(ctx map[string]interface{}) string {
	if ctx == nil {
		return ""
	}

	requestID, ok := ctx["request_id"]
	if !ok {
		return ""
	}

	requestIDStr, ok := requestID.(string)
	if !ok {
		return ""
	}

	return requestIDStr
}
