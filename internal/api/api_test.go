package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestUserHeader(t *testing.T) {
	for _, tc := range []struct {
		values []string
		want   int
	}{
		{nil, 400}, {[]string{"alice", "bob"}, 400}, {[]string{"a b"}, 400},
		{[]string{strings.Repeat("x", 65)}, 400}, {[]string{"Ivan_42-A"}, 204},
	} {
		r := httptest.NewRequest("GET", "/", nil)
		for _, v := range tc.values {
			r.Header.Add("X-User-ID", v)
		}
		w := httptest.NewRecorder()
		WithUser(func(w http.ResponseWriter, r *http.Request, id string) {
			if id != "Ivan_42-A" {
				t.Errorf("unexpected user %q", id)
			}
			w.WriteHeader(204)
		})(w, r)
		if w.Code != tc.want {
			t.Errorf("%v: got %d, want %d", tc.values, w.Code, tc.want)
		}
	}
}

func TestDecode(t *testing.T) {
	for _, tc := range []struct {
		body  string
		valid bool
	}{
		{`{"amount":1}`, true}, {`{"amount":0.1}`, false},
		{`{"amount":1,"user_id":"another"}`, false}, {`{"amount":1}{}`, false},
		{strings.Repeat(" ", 8192) + `{"amount":1}`, false},
	} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest("POST", "/", strings.NewReader(tc.body))
		var target struct {
			Amount int64 `json:"amount"`
		}
		if ok := Decode(w, r, &target); ok != tc.valid || !ok && w.Code != 400 {
			t.Errorf("%.60s: ok=%v status=%d", tc.body, ok, w.Code)
		}
	}
}
