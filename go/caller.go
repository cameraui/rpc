package rpc

import (
	"context"
	"strings"
)

// CallerRoleHeader is the header the camera.ui proxy sets on every message of a viewer connection.
const CallerRoleHeader = "Cui-Role"

// CallerConnHeader is the header the camera.ui proxy sets with the connection id of a viewer connection.
const CallerConnHeader = "Cui-Conn"

const viewerRole = "viewer"

type callerKey struct{}

// CallerIsViewer reports whether the call behind ctx came from a viewer account.
func CallerIsViewer(ctx context.Context) bool {
	viewer, _ := ctx.Value(callerKey{}).(bool)
	return viewer
}

func withCaller(ctx context.Context, viewer bool) context.Context {
	if !viewer {
		return ctx
	}
	return context.WithValue(ctx, callerKey{}, true)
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
	if id, ok := msg["id"]; ok && !ownSubject(id, own) {
		return false
	}
	setup, ok := msg["params"].(map[string]any)
	if list, isList := msg["params"].([]any); isList && len(list) > 0 {
		setup, ok = list[0].(map[string]any)
	}
	if !ok {
		return true
	}
	// a viewer may not subscribe to stream subjects, a stream from one could only feed someone else's
	if _, stream := setup["__stream"]; stream {
		return false
	}
	if _, stream := setup["__streamSubject"]; stream {
		return false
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
