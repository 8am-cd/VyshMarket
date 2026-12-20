package messaging

import (
	"testing"
	"vyshmarket/internal/api"
)

const orderID = "7e823e32-67cd-4a59-9f35-5acd88c4ddba"

func TestPaymentRequest(t *testing.T) {
	for _, tc := range []struct {
		req   Request
		valid bool
	}{
		{Request{orderID, "test", api.MaxAmount}, true},
		{Request{orderID, "test", 0}, false},
		{Request{orderID, "test", api.MaxAmount + 1}, false},
		{Request{orderID, "", 1}, false},
		{Request{"1e823e32-67cd-4a59-9f35-5acd88c4ddba", "test", 1}, false},
	} {
		if tc.req.Valid(orderID) != tc.valid {
			t.Errorf("unexpected validation for %+v", tc.req)
		}
	}
}

func TestResult(t *testing.T) {
	for _, tc := range []struct {
		status, reason string
		valid          bool
	}{
		{"FINISHED", "", true}, {"CANCELLED", "account_missing", true},
		{"CANCELLED", "insufficient_funds", true}, {"CANCELLED", "", false},
		{"NEW", "", false}, {"FINISHED", "account_missing", false},
	} {
		result := Result{orderID, tc.status, tc.reason}
		if result.Valid(orderID) != tc.valid || result.Valid("other") {
			t.Errorf("unexpected validation for %+v", result)
		}
	}
}
