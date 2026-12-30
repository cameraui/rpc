package rpc

import (
	"context"
	"slices"
	"strings"

	"github.com/nats-io/nats.go"
)

// CallerRoleHeader is the header the camera.ui proxy sets on every message of a viewer connection.
const CallerRoleHeader = "Cui-Role"

// CallerConnHeader is the header the camera.ui proxy sets with the connection id of a viewer connection.
const CallerConnHeader = "Cui-Conn"

// CallerUserHeader is the header the camera.ui proxy sets with the id of the account behind a message.
const CallerUserHeader = "Cui-User"

// CallerAccessHeader is the header the camera.ui proxy sets with the key of the access that account has.
const CallerAccessHeader = "Cui-Access"

const viewerRole = "viewer"

type callerKey struct{}

// AuthorizeFunc decides on a call with a known caller before its method runs, its error goes back in place of the result.
type AuthorizeFunc func(ctx context.Context, caller Caller, method string, args []any) error

// Caller is the account behind a call that came in through the camera.ui proxy.
type Caller struct {
	Viewer bool
	UserID string
	Access string
}

type callerCall struct {
	caller    Caller
	method    string
	authorize AuthorizeFunc
}

// CallerFrom returns the account behind ctx, and false for a call of the server or a plugin.
func CallerFrom(ctx context.Context) (Caller, bool) {
	call, ok := ctx.Value(callerKey{}).(*callerCall)
	if !ok {
		return Caller{}, false
	}
	return call.caller, true
}

// CallerIsViewer reports whether the call behind ctx came from a viewer account.
func CallerIsViewer(ctx context.Context) bool {
	caller, _ := CallerFrom(ctx)
	return caller.Viewer
}

func withCaller(ctx context.Context, caller *Caller, method string, authorize AuthorizeFunc) context.Context {
	if caller == nil {
		return ctx
	}
	return context.WithValue(ctx, callerKey{}, &callerCall{caller: *caller, method: method, authorize: authorize})
}

func authorizeCall(ctx context.Context, args []any) error {
	call, ok := ctx.Value(callerKey{}).(*callerCall)
	if !ok || call.authorize == nil {
		return nil
	}
	return call.authorize(ctx, call.caller, call.method, args)
}

func callerFromHeader(header nats.Header) *Caller {
	viewer := slices.Contains(header.Values(CallerRoleHeader), viewerRole)
	userID := lastValue(header, CallerUserHeader)
	if !viewer && userID == "" {
		return nil
	}
	return &Caller{Viewer: viewer, UserID: userID, Access: lastValue(header, CallerAccessHeader)}
}

// the proxy appends its own headers last
func lastValue(header nats.Header, key string) string {
	values := header.Values(key)
	if len(values) == 0 {
		return ""
	}
	return values[len(values)-1]
}

// the responder answers on subjects built from these fields, with its own credentials
func boundToConnection(data []byte, connID string) bool {
	decoded, err := DecodeMessage(data)
	if err != nil {
		return false
	}
	msg, ok := decoded.(map[string]any)
	if !ok {
		return true
	}
	own := connID + "."
	id, hasID := msg["id"]
	if hasID && !ownSubject(id, own) {
		return false
	}
	setup, ok := msg["params"].(map[string]any)
	if list, isList := msg["params"].([]any); isList && len(list) > 0 {
		setup, ok = list[0].(map[string]any)
	}
	if !ok {
		return true
	}
	// the subject ends in the id of the call, any other would feed someone else's stream
	_, isStream := setup["__stream"]
	if subject, ok := setup["__streamSubject"]; ok || isStream {
		if !hasID || !ownSubject(subject, streamSubjectPrefix) || !strings.HasSuffix(subject.(string), "."+id.(string)) {
			return false
		}
	}
	if iteratorID, ok := setup["__iteratorId"]; ok && !ownSubject(iteratorID, own) {
		return false
	}
	subject, ok := setup["__callbackSubject"]
	return !ok || ownSubject(subject, callbackSubjectPrefix+own) || ownSubject(subject, pullCallbackSubjectPrefix+own)
}

func ownSubject(value any, prefix string) bool {
	text, ok := value.(string)
	return ok && len(text) > len(prefix) && strings.HasPrefix(text, prefix) && !strings.ContainsAny(text, " \t\r\n*>")
}
