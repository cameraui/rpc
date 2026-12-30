package rpc

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

type callerHandler struct{}

func (*callerHandler) Viewer(ctx context.Context) bool {
	return CallerIsViewer(ctx)
}

func (*callerHandler) Echo(ctx context.Context, _ string) bool {
	return CallerIsViewer(ctx)
}

func (*callerHandler) Stream(ctx context.Context) <-chan bool {
	values := make(chan bool, 1)
	values <- CallerIsViewer(ctx)
	close(values)
	return values
}

func callAs(t *testing.T, nc *nats.Conn, id string, header nats.Header) any {
	t.Helper()
	data, err := Encode(RPCMessage{ID: id, Params: []any{}})
	if err != nil {
		t.Fatal(err)
	}
	var response RPCResponse
	firstReply(t, nc, "rpc.reply."+id, &response, &nats.Msg{Subject: "rpc.who.viewer", Data: data, Header: header})
	return response.Result
}

func firstReply(t *testing.T, nc *nats.Conn, subject string, into any, msgs ...*nats.Msg) {
	t.Helper()
	replies, err := nc.SubscribeSync(subject)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range msgs {
		if err := nc.PublishMsg(m); err != nil {
			t.Fatal(err)
		}
	}
	msg, err := replies.NextMsg(3 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := DecodeMessageInto(msg.Data, into); err != nil {
		t.Fatal(err)
	}
}

func startCallerServer(t *testing.T) *nats.Conn {
	t.Helper()
	s := startFakeNATS(t)
	server := connectFake(t, s, nil)
	if _, err := server.RegisterHandler("who", &callerHandler{}); err != nil {
		t.Fatal(err)
	}
	nc, err := nats.Connect(s.url())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return nc
}

func TestAChunkedRequestKeepsItsViewerCaller(t *testing.T) {
	nc := startCallerServer(t)
	data, err := Encode(RPCMessage{ID: "big", Params: []any{strings.Repeat("x", 1000)}})
	if err != nil {
		t.Fatal(err)
	}
	msgs := chunkedMessages(t, "rpc.who.echo", "t1", data)
	msgs[0].Header.Add(CallerRoleHeader, viewerRole)

	var response RPCResponse
	firstReply(t, nc, "rpc.reply.big", &response, msgs...)
	if response.Result != true {
		t.Errorf("chunked call with the header: viewer = %v", response.Result)
	}
}

func TestAStreamHandlerSeesItsViewerCaller(t *testing.T) {
	nc := startCallerServer(t)
	data, err := Encode(RPCMessage{ID: "s1", Params: map[string]any{"__stream": true, "__streamSubject": "stream.s1"}})
	if err != nil {
		t.Fatal(err)
	}

	var first StreamMessage
	firstReply(t, nc, "stream.s1", &first, &nats.Msg{Subject: "rpc.who.stream", Data: data, Header: nats.Header{CallerRoleHeader: {viewerRole}}})
	if first.Type != "data" || first.Data != true {
		t.Errorf("stream with the header: first message = %+v", first)
	}
}

func TestHandlerSeesAViewerCaller(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []HandlerOption
	}{
		{"per method", nil},
		{"namespace", []HandlerOption{WithNamespaceSubscription()}},
		{"lane", []HandlerOption{WithDropExpired("viewer")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := startFakeNATS(t)
			server := connectFake(t, s, nil)
			if _, err := server.RegisterHandler("who", &callerHandler{}, tc.opts...); err != nil {
				t.Fatal(err)
			}
			nc, err := nats.Connect(s.url())
			if err != nil {
				t.Fatal(err)
			}
			defer nc.Close()

			if got := callAs(t, nc, "plain", nil); got != false {
				t.Errorf("call without the header: viewer = %v", got)
			}
			if got := callAs(t, nc, "forged", nats.Header{CallerRoleHeader: {"admin", viewerRole}}); got != true {
				t.Errorf("call with the header: viewer = %v", got)
			}
		})
	}
}

func TestViewerCallIsBoundToItsConnection(t *testing.T) {
	onC1 := nats.Header{CallerRoleHeader: {viewerRole}, CallerConnHeader: {"c1"}}
	for _, tc := range []struct {
		name    string
		method  string
		msg     map[string]any
		header  nats.Header
		answers bool
	}{
		{"own call", "viewer", map[string]any{"id": "c1.1", "params": []any{}}, onC1, true},
		{"old proxy", "viewer", map[string]any{"id": "c2.1", "params": []any{}}, nats.Header{CallerRoleHeader: {viewerRole}}, true},
		{"foreign id", "viewer", map[string]any{"id": "c2.1", "params": []any{}}, onC1, false},
		{"wildcard id", "viewer", map[string]any{"id": "c1.>", "params": []any{}}, onC1, false},
		{"unknown method", "missing", map[string]any{"id": "c2.1", "params": []any{}}, onC1, false},
		{"foreign iterator", "stream", map[string]any{"id": "c1.2", "params": []any{map[string]any{"__pullIterator": true, "__iteratorId": "c2.2", "args": []any{}}}}, onC1, false},
		{"foreign callback", "viewer", map[string]any{"id": "c1.3", "params": map[string]any{"__callback": true, "__callbackSubject": "rpc.cb.c2.3", "args": []any{}}}, onC1, false},
		{"own stream", "stream", map[string]any{"id": "c1.4", "params": map[string]any{"__stream": true, "__streamSubject": "stream.x.c1.4", "args": []any{}}}, onC1, true},
		{"foreign stream", "stream", map[string]any{"id": "c1.4", "params": map[string]any{"__stream": true, "__streamSubject": "stream.x.c2.4", "args": []any{}}}, onC1, false},
		{"stream of another call", "stream", map[string]any{"id": "c1.4", "params": map[string]any{"__stream": true, "__streamSubject": "stream.x.c1.5", "args": []any{}}}, onC1, false},
		{"own stream subject on a foreign callback", "viewer", map[string]any{"id": "c1.4", "params": map[string]any{"__callback": true, "__streamSubject": "stream.x.c1.4", "__callbackSubject": "rpc.cb.c2.3", "args": []any{}}}, onC1, false},
		{"own stream subject on a foreign iterator", "stream", map[string]any{"id": "c1.4", "params": []any{map[string]any{"__pullIterator": true, "__streamSubject": "stream.x.c1.4", "__iteratorId": "c2.2", "args": []any{}}}}, onC1, false},
		{"stream without an id", "stream", map[string]any{"params": map[string]any{"__stream": true, "__streamSubject": "stream.x.c1.4", "args": []any{}}}, onC1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := startFakeNATS(t)
			server := connectFake(t, s, nil)
			if _, err := server.RegisterHandler("who", &callerHandler{}, WithNamespaceSubscription()); err != nil {
				t.Fatal(err)
			}
			nc, err := nats.Connect(s.url())
			if err != nil {
				t.Fatal(err)
			}
			defer nc.Close()

			sent := "rpc.who." + tc.method
			all, err := nc.SubscribeSync(">")
			if err != nil {
				t.Fatal(err)
			}
			data, err := Encode(tc.msg)
			if err != nil {
				t.Fatal(err)
			}
			if err := nc.PublishMsg(&nats.Msg{Subject: sent, Data: data, Header: tc.header}); err != nil {
				t.Fatal(err)
			}
			var answered []string
			for {
				msg, err := all.NextMsg(300 * time.Millisecond)
				if err != nil {
					break
				}
				if msg.Subject != sent {
					answered = append(answered, msg.Subject)
				}
			}
			if (len(answered) > 0) != tc.answers {
				t.Errorf("published %v, want an answer: %v", answered, tc.answers)
			}
		})
	}
}

type whoHandler struct {
	seen  chan Caller
	calls atomic.Int32
}

func (h *whoHandler) note(ctx context.Context) {
	h.calls.Add(1)
	caller, _ := CallerFrom(ctx)
	h.seen <- caller
}

func (h *whoHandler) Call(ctx context.Context, _ string) string {
	h.note(ctx)
	return "ran"
}

func (h *whoHandler) Items(ctx context.Context, _ string) <-chan int {
	h.note(ctx)
	items := make(chan int)
	close(items)
	return items
}

func (h *whoHandler) Watch(ctx context.Context, _ string, _ func(int)) func() {
	h.note(ctx)
	return func() {}
}

func (h *whoHandler) Frames(ctx context.Context, _ string, _ *CallbackInvoker) <-chan struct{} {
	h.note(ctx)
	frames := make(chan struct{})
	close(frames)
	return frames
}

func startWhoServer(t *testing.T, opts ...HandlerOption) (*whoHandler, *nats.Conn) {
	t.Helper()
	s := startFakeNATS(t)
	server := connectFake(t, s, nil)
	handler := &whoHandler{seen: make(chan Caller, 8)}
	if _, err := server.RegisterHandler("who", handler, opts...); err != nil {
		t.Fatal(err)
	}
	nc, err := nats.Connect(s.url())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return handler, nc
}

func TestCallerFromHeaders(t *testing.T) {
	for _, tc := range []struct {
		name   string
		header nats.Header
		want   Caller
		known  bool
	}{
		{"server", nil, Caller{}, false},
		{"access without a user", nats.Header{CallerAccessHeader: {"h1"}}, Caller{}, false},
		{"admin", nats.Header{CallerUserHeader: {"u1"}}, Caller{UserID: "u1"}, true},
		{"viewer", nats.Header{CallerRoleHeader: {viewerRole}, CallerUserHeader: {"u1"}, CallerAccessHeader: {"h1"}}, Caller{Viewer: true, UserID: "u1", Access: "h1"}, true},
		{"viewer of an old server", nats.Header{CallerRoleHeader: {viewerRole}}, Caller{Viewer: true}, true},
		{"forged values first", nats.Header{CallerRoleHeader: {"admin", viewerRole}, CallerUserHeader: {"boss", "u1"}, CallerAccessHeader: {"all", "h1"}}, Caller{Viewer: true, UserID: "u1", Access: "h1"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			caller, known := CallerFrom(withCaller(t.Context(), callerFromHeader(tc.header), "call", nil))
			if caller != tc.want || known != tc.known {
				t.Errorf("caller = %+v, %v, want %+v, %v", caller, known, tc.want, tc.known)
			}
		})
	}
}

var sessionKinds = []struct {
	method string
	reply  string
	params any
}{
	{"call", "rpc.reply.r1", []any{"cam1"}},
	{"items", "rpc.reply.r1", []any{map[string]any{"__pullIterator": true, "args": []any{"cam1"}}}},
	{"watch", "rpc.reply.r1", []any{map[string]any{"__callback": true, "__callbackSubject": "rpc.cb.r1", "args": []any{"cam1"}}}},
	{"frames", "rpc.reply.r1", []any{map[string]any{"__pullCallback": true, "__callbackSubject": "_rpc.cb.r1", "args": []any{"cam1"}}}},
	{"items", "stream.r1", map[string]any{"__stream": true, "__streamSubject": "stream.r1", "args": []any{"cam1"}}},
}

func TestAuthorizeDecidesBeforeTheMethodRuns(t *testing.T) {
	user := nats.Header{CallerRoleHeader: {viewerRole}, CallerUserHeader: {"u1"}, CallerAccessHeader: {"h1"}}
	for _, opts := range [][]HandlerOption{nil, {WithNamespaceSubscription()}, {WithDropExpired()}, {WithMethodConcurrency(map[string]int{"call": 4})}} {
		for _, kind := range sessionKinds {
			for _, allowed := range []bool{true, false} {
				t.Run(fmt.Sprintf("%d options/%s on %s/allowed %v", len(opts), kind.method, kind.reply, allowed), func(t *testing.T) {
					asked := make(chan []any, 1)
					authorize := func(_ context.Context, caller Caller, method string, args []any) error {
						asked <- append([]any{caller.UserID, method}, args...)
						if !allowed {
							return NewRPCException(ErrCodeForbidden, "no")
						}
						return nil
					}
					handler, nc := startWhoServer(t, append(opts, WithAuthorize(authorize))...)
					data, err := Encode(RPCMessage{ID: "r1", Params: kind.params})
					if err != nil {
						t.Fatal(err)
					}
					var response struct {
						Error *RPCError `msgpack:"error"`
					}
					firstReply(t, nc, kind.reply, &response, &nats.Msg{Subject: "rpc.who." + kind.method, Data: data, Header: user})

					if got, want := <-asked, []any{"u1", kind.method, "cam1"}; !slices.Equal(got, want) {
						t.Errorf("asked = %v, want %v", got, want)
					}
					if allowed {
						if want := (Caller{Viewer: true, UserID: "u1", Access: "h1"}); response.Error != nil || <-handler.seen != want {
							t.Errorf("allowed call: error = %+v, caller other than %+v", response.Error, want)
						}
						return
					}
					if response.Error == nil || response.Error.Code != ErrCodeForbidden || handler.calls.Load() != 0 {
						t.Errorf("refused call: error = %+v, calls = %d", response.Error, handler.calls.Load())
					}
				})
			}
		}
	}
}

func TestAuthorizeIsNotAskedForTheServer(t *testing.T) {
	handler, nc := startWhoServer(t, WithAuthorize(func(context.Context, Caller, string, []any) error {
		return NewRPCException(ErrCodeForbidden, "no")
	}))
	data, err := Encode(RPCMessage{ID: "r1", Params: []any{"cam1"}})
	if err != nil {
		t.Fatal(err)
	}
	var response RPCResponse
	firstReply(t, nc, "rpc.reply.r1", &response, &nats.Msg{Subject: "rpc.who.call", Data: data})
	if response.Error != nil || response.Result != "ran" || handler.calls.Load() != 1 {
		t.Errorf("response = %+v, calls = %d", response, handler.calls.Load())
	}
}
