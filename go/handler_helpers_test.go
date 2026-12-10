package rpc

import (
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestCoerceValueNumeric(t *testing.T) {
	tests := []struct {
		name   string
		val    any
		target reflect.Type
		want   any
	}{
		{"int64 to int", int64(5), reflect.TypeFor[int](), 5},
		{"int64 to float64", int64(5), reflect.TypeFor[float64](), float64(5)},
		{"float64 to int", float64(7), reflect.TypeFor[int](), 7},
		{"float64 to float32", float64(1.5), reflect.TypeFor[float32](), float32(1.5)},
		{"int64 to uint", int64(9), reflect.TypeFor[uint](), uint(9)},
		{"fraction to int64", 1796941381304687.5, reflect.TypeFor[int64](), int64(1796941381304687)},
		{"negative fraction to int", -2.5, reflect.TypeFor[int](), -2},
		{"bytes to string", []byte("ab"), reflect.TypeFor[string](), "ab"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v, err := coerceValue(tt.val, tt.target)
			if err != nil {
				t.Fatal(err)
			}
			if got := v.Interface(); got != tt.want {
				t.Errorf("coerceValue = %v (%T), want %v (%T)", got, got, tt.want, tt.want)
			}
		})
	}
}

func TestCoerceValueRejectsWhatDoesNotFit(t *testing.T) {
	tests := []struct {
		name   string
		val    any
		target reflect.Type
	}{
		{"number to string", int64(65), reflect.TypeFor[string]()},
		{"string to int", "1", reflect.TypeFor[int]()},
		{"number to bool", int64(1), reflect.TypeFor[bool]()},
		{"NaN to int", math.NaN(), reflect.TypeFor[int64]()},
		{"infinity to int", math.Inf(1), reflect.TypeFor[int64]()},
		{"overflow to int", 1e300, reflect.TypeFor[int64]()},
		{"number in a string slice", []any{"a", int64(65)}, reflect.TypeFor[[]string]()},
		{"string in a struct", map[string]any{"x": "3"}, reflect.TypeFor[struct {
			X int `msgpack:"x"`
		}]()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if v, err := coerceValue(tt.val, tt.target); err == nil {
				t.Errorf("coerceValue = %#v, want an error", v.Interface())
			}
		})
	}
}

func TestCoerceValueNil(t *testing.T) {
	got, err := coerceValue(nil, reflect.TypeFor[string]())
	if err != nil || got.Interface() != "" {
		t.Errorf("coerceValue(nil) = %v, %v, want zero string", got, err)
	}
}

func TestCoerceValueDirectAssign(t *testing.T) {
	got, err := coerceValue("hello", reflect.TypeFor[string]())
	if err != nil || got.Interface() != "hello" {
		t.Errorf("coerceValue = %v, %v, want hello", got, err)
	}
}

func TestCoerceValueSliceOfFloats(t *testing.T) {
	in := []any{int64(1), int64(2), int64(3)}
	got, err := coerceValue(in, reflect.TypeFor[[]float64]())
	if err != nil {
		t.Fatal(err)
	}
	out, ok := got.Interface().([]float64)
	if !ok {
		t.Fatalf("type = %T, want []float64", got.Interface())
	}
	if !reflect.DeepEqual(out, []float64{1, 2, 3}) {
		t.Errorf("got %v, want [1 2 3]", out)
	}
}

func TestCoerceValueMapToStruct(t *testing.T) {
	type point struct {
		X int `msgpack:"x"`
		Y int `msgpack:"y"`
	}
	in := map[string]any{"x": int64(3), "y": int64(4)}
	got, err := coerceValue(in, reflect.TypeFor[point]())
	if err != nil {
		t.Fatal(err)
	}
	out, ok := got.Interface().(point)
	if !ok {
		t.Fatalf("type = %T, want point", got.Interface())
	}
	if out.X != 3 || out.Y != 4 {
		t.Errorf("got %+v, want {3 4}", out)
	}
}

func TestCoerceValueTruncatesFractionsInFields(t *testing.T) {
	type slice struct {
		Day     string `msgpack:"day"`
		StartUs int64  `msgpack:"startUs"`
		EndUs   int64  `msgpack:"endUs"`
	}
	type request struct {
		Cameras []string `msgpack:"cameras"`
		Slices  []slice  `msgpack:"slices"`
		Scale   float32  `msgpack:"scale"`
	}
	in := map[string]any{
		"cameras": []any{"cam"},
		"slices":  []any{map[string]any{"day": "2026-12-10", "startUs": 1796941381304687.5, "endUs": float64(1796941441000000)}},
		"scale":   0.75,
	}
	got, err := coerceValue(in, reflect.TypeFor[request]())
	if err != nil {
		t.Fatal(err)
	}
	want := request{Cameras: []string{"cam"}, Slices: []slice{{Day: "2026-12-10", StartUs: 1796941381304687, EndUs: 1796941441000000}}, Scale: 0.75}
	if !reflect.DeepEqual(got.Interface(), want) {
		t.Errorf("got %+v, want %+v", got.Interface(), want)
	}
}

func TestCallHandlerRejectsAnArgumentThatDoesNotFit(t *testing.T) {
	type query struct {
		From int64 `msgpack:"from"`
	}
	called := false
	fn := reflect.ValueOf(func(q query) { called = true })
	_, err := callHandler(t.Context(), fn, []any{map[string]any{"from": "yesterday"}})
	var rpcErr *RPCException
	if !errors.As(err, &rpcErr) || rpcErr.Code != ErrCodeInvalidParams || !strings.Contains(rpcErr.Msg, "argument 1") {
		t.Fatalf("err = %v, want INVALID_PARAMS for argument 1", err)
	}
	if called {
		t.Error("the handler ran with an empty query")
	}
}

func TestDispatchCallbackSkipsValuesThatDoNotFit(t *testing.T) {
	calls := 0
	dispatchCallback(func(n int64) { calls++ }, []any{"x"})
	dispatchCallback(func(n int64) { calls++ }, []any{2.5})
	if calls != 1 {
		t.Errorf("callback ran %d times, want once", calls)
	}
}

type helperHandler struct{}

func (h *helperHandler) Sum(nums ...int) int {
	s := 0
	for _, n := range nums {
		s += n
	}
	return s
}

func (h *helperHandler) Multi() (s string, n int, err error) {
	return "x", 7, nil
}

func (h *helperHandler) NoReturn(name string) {}

func (h *helperHandler) Fail() error {
	return errors.New("boom")
}

func (h *helperHandler) Echo(s string) string {
	return s
}

func TestCallHandlerVariadic(t *testing.T) {
	methods := ExtractMethods(&helperHandler{})
	got, err := callHandler(t.Context(), methods["sum"], []any{int64(1), int64(2), int64(3), int64(4)})
	if err != nil {
		t.Fatal(err)
	}
	if got != 10 {
		t.Errorf("sum = %v, want 10", got)
	}
}

func TestCallHandlerMultiReturn(t *testing.T) {
	methods := ExtractMethods(&helperHandler{})
	got, err := callHandler(t.Context(), methods["multi"], nil)
	if err != nil {
		t.Fatal(err)
	}
	vals, ok := got.([]any)
	if !ok {
		t.Fatalf("type = %T, want []any", got)
	}
	if len(vals) != 2 || vals[0] != "x" || vals[1] != 7 {
		t.Errorf("multi = %v, want [x 7]", vals)
	}
}

func TestCallHandlerNoReturn(t *testing.T) {
	methods := ExtractMethods(&helperHandler{})
	got, err := callHandler(t.Context(), methods["noReturn"], []any{"name"})
	if err != nil {
		t.Fatal(err)
	}
	if got != nil {
		t.Errorf("noReturn result = %v, want nil", got)
	}
}

func TestCallHandlerErrorReturn(t *testing.T) {
	methods := ExtractMethods(&helperHandler{})
	_, err := callHandler(t.Context(), methods["fail"], nil)
	if err == nil || err.Error() != "boom" {
		t.Errorf("err = %v, want boom", err)
	}
}

func TestCallHandlerScalarParam(t *testing.T) {
	methods := ExtractMethods(&helperHandler{})
	// a scalar param is wrapped into a single-arg call
	got, err := callHandler(t.Context(), methods["echo"], "direct")
	if err != nil {
		t.Fatal(err)
	}
	if got != "direct" {
		t.Errorf("echo = %v, want direct", got)
	}
}

func TestCallHandlerMissingArgsZeroFilled(t *testing.T) {
	methods := ExtractMethods(&helperHandler{})
	got, err := callHandler(t.Context(), methods["echo"], []any{})
	if err != nil {
		t.Fatal(err)
	}
	if got != "" {
		t.Errorf("echo = %v, want empty string", got)
	}
}

type propHandler struct {
	Count int `rpc_prop:"count"`
}

func TestExtractMethodsRPCProp(t *testing.T) {
	h := &propHandler{Count: 5}
	methods := ExtractMethods(h)

	if _, ok := methods["count"]; !ok {
		t.Error("missing getter count")
	}
	if _, ok := methods["setCount"]; !ok {
		t.Error("missing setter setCount")
	}

	got, err := callHandler(t.Context(), methods["count"], nil)
	if err != nil {
		t.Fatal(err)
	}
	if got != 5 {
		t.Errorf("getter = %v, want 5", got)
	}

	if _, err := callHandler(t.Context(), methods["setCount"], []any{int64(9)}); err != nil {
		t.Fatal(err)
	}
	if h.Count != 9 {
		t.Errorf("after setCount = %d, want 9", h.Count)
	}
}

func TestExtractMethodsMapNonFuncValue(t *testing.T) {
	handler := map[string]any{
		"version": "1.0.0",
		"greet":   func(name string) string { return "hi " + name },
		"_hidden": func() {},
	}
	methods := ExtractMethods(handler)

	if _, ok := methods["_hidden"]; ok {
		t.Error("underscore-prefixed key should be skipped")
	}

	got, err := callHandler(t.Context(), methods["version"], nil)
	if err != nil {
		t.Fatal(err)
	}
	if got != "1.0.0" {
		t.Errorf("version getter = %v, want 1.0.0", got)
	}
}

func TestExtractMethodsNilPointer(t *testing.T) {
	var h *helperHandler
	methods := ExtractMethods(h)
	if len(methods) != 0 {
		t.Errorf("nil pointer handler produced %d methods", len(methods))
	}
}

func TestExtractStreamParams(t *testing.T) {
	t.Run("map", func(t *testing.T) {
		subj, args := extractStreamParams(map[string]any{
			"__streamSubject": "stream.1",
			"args":            []any{"a", int64(2)},
		})
		if subj != "stream.1" {
			t.Errorf("subject = %v, want stream.1", subj)
		}
		if len(args) != 2 {
			t.Errorf("args len = %d, want 2", len(args))
		}
	})

	t.Run("struct", func(t *testing.T) {
		subj, args := extractStreamParams(StreamParams{
			Stream: true, StreamSubject: "stream.2", Args: []any{"x"},
		})
		if subj != "stream.2" || len(args) != 1 {
			t.Errorf("subject=%v args=%v", subj, args)
		}
	})

	t.Run("unknown", func(t *testing.T) {
		subj, args := extractStreamParams("nope")
		if subj != "" || args != nil {
			t.Errorf("expected empty, got %q %v", subj, args)
		}
	})
}

func TestExtractPullIteratorParams(t *testing.T) {
	t.Run("explicit id", func(t *testing.T) {
		id, args := extractPullIteratorParams(map[string]any{
			"__pullIterator": true, "__iteratorId": "it1", "args": []any{int64(1)},
		}, "def")
		if id != "it1" || len(args) != 1 {
			t.Errorf("id=%v args=%v", id, args)
		}
	})

	t.Run("default id", func(t *testing.T) {
		id, _ := extractPullIteratorParams(map[string]any{"__pullIterator": true}, "def")
		if id != "def" {
			t.Errorf("id = %v, want def", id)
		}
	})

	t.Run("struct", func(t *testing.T) {
		id, args := extractPullIteratorParams(PullIteratorParams{
			PullIterator: true, IteratorID: "", Args: []any{"a"},
		}, "fallback")
		if id != "fallback" || len(args) != 1 {
			t.Errorf("id=%v args=%v", id, args)
		}
	})

	t.Run("slice wrapped", func(t *testing.T) {
		id, _ := extractPullIteratorParams([]any{
			map[string]any{"__pullIterator": true, "__iteratorId": "wrapped"},
		}, "def")
		if id != "wrapped" {
			t.Errorf("id = %v, want wrapped", id)
		}
	})
}

func TestExtractPullCallbackParams(t *testing.T) {
	t.Run("map", func(t *testing.T) {
		id, subj, oneway, args := extractPullCallbackParams(map[string]any{
			"__pullCallback":    true,
			"__iteratorId":      "it1",
			"__callbackSubject": "cb.1",
			"__onewayMethods":   []any{"onData", "onEnd"},
			"args":              []any{int64(1)},
		}, "def")
		if id != "it1" || subj != "cb.1" {
			t.Errorf("id=%v subj=%v", id, subj)
		}
		if len(oneway) != 2 || oneway[0] != "onData" {
			t.Errorf("oneway = %v", oneway)
		}
		if len(args) != 1 {
			t.Errorf("args len = %d", len(args))
		}
	})

	t.Run("struct", func(t *testing.T) {
		id, subj, oneway, _ := extractPullCallbackParams(PullCallbackParams{
			PullCallback:    true,
			IteratorID:      "",
			CallbackSubject: "cb.2",
			OnewayMethods:   []string{"x"},
		}, "fallback")
		if id != "fallback" || subj != "cb.2" || len(oneway) != 1 {
			t.Errorf("id=%v subj=%v oneway=%v", id, subj, oneway)
		}
	})

	t.Run("non-pull-callback", func(t *testing.T) {
		id, subj, oneway, args := extractPullCallbackParams("nope", "def")
		if id != "def" || subj != "" || oneway != nil || args != nil {
			t.Errorf("unexpected: %v %v %v %v", id, subj, oneway, args)
		}
	})
}

func TestIsPullCallbackRequest(t *testing.T) {
	tests := []struct {
		name   string
		params any
		want   bool
	}{
		{"map true", map[string]any{"__pullCallback": true}, true},
		{"map false", map[string]any{"__pullCallback": false}, false},
		{"struct", PullCallbackParams{PullCallback: true}, true},
		{"slice wrapped", []any{map[string]any{"__pullCallback": true}}, true},
		{"nil", nil, false},
		{"unrelated map", map[string]any{"foo": "bar"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isPullCallbackRequest(tt.params); got != tt.want {
				t.Errorf("isPullCallbackRequest() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestToCamelCaseUnicode(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"Über", "über"},
		{"X", "x"},
		{"已Done", "已Done"},
	}
	for _, tt := range tests {
		if got := toCamelCase(tt.input); got != tt.want {
			t.Errorf("toCamelCase(%q) = %q, want %q", tt.input, got, tt.want)
		}
	}
}

func TestForeignControlSubjectSkipsHandler(t *testing.T) {
	called := false
	fn := reflect.ValueOf(func(cb func(string)) { called = true })
	target := "rpc.other.method"

	handleStreamRequestGo(t.Context(), nil, fn, nil, target, "id", nil, nil, false)
	if _, err := handleCallbackRequestGo(t.Context(), fn, nil, target, "id", nil, nil, nil); err == nil {
		t.Error("callback: foreign subject accepted")
	}
	if _, err := handlePullCallbackRequestGo(t.Context(), fn, nil, "id", target, nil, nil, nil, nil); err == nil {
		t.Error("pull-callback: foreign subject accepted")
	}
	if called {
		t.Error("handler ran for a foreign control subject")
	}
}

func TestIsControlSubject(t *testing.T) {
	tests := []struct {
		subject, prefix string
		want            bool
	}{
		{"stream.rpc.ns.m.abc", streamSubjectPrefix, true},
		{"stream.", streamSubjectPrefix, false},
		{"rpc.ns.m", streamSubjectPrefix, false},
		{"rpc.cb.abc", callbackSubjectPrefix, true},
		{"_rpc.cb.abc", callbackSubjectPrefix, false},
		{"_rpc.cb.abc", pullCallbackSubjectPrefix, true},
		{"", pullCallbackSubjectPrefix, false},
	}
	for _, tt := range tests {
		if got := isControlSubject(tt.subject, tt.prefix); got != tt.want {
			t.Errorf("isControlSubject(%q, %q) = %v, want %v", tt.subject, tt.prefix, got, tt.want)
		}
	}
}
