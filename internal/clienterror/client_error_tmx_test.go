package clienterror

import (
	"errors"
	"net/http"
	"testing"
)

type tmxStatusError struct {
	status int
	msg    string
}

func (e tmxStatusError) Error() string   { return e.msg }
func (e tmxStatusError) StatusCode() int { return e.status }

func TestIsGoogleEntityNotFound(t *testing.T) {
	const body = `{ "error": { "code": 404, "message": "Requested entity was not found.", "status": "NOT_FOUND" } }`
	tests := []struct {
		name   string
		status int
		err    error
		want   bool
	}{
		{"google 404 body", http.StatusNotFound, errors.New(body), true},
		{"status from error", 0, tmxStatusError{status: http.StatusNotFound, msg: body}, true},
		{"same text on another status", http.StatusBadGateway, errors.New(body), false},
		{"explicit model not found", http.StatusNotFound, errors.New(`{"error":{"code":"model_not_found","message":"The model x does not exist."}}`), false},
		{"other 404", http.StatusNotFound, errors.New("page not found"), false},
		{"nil", http.StatusNotFound, nil, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := IsGoogleEntityNotFound(test.status, test.err); got != test.want {
				t.Fatalf("IsGoogleEntityNotFound() = %v, want %v", got, test.want)
			}
			// Not a request fault: the conductor must still try other credentials.
			if test.want && IsRequestFault(test.status, test.err) {
				t.Fatal("IsRequestFault() = true, want false")
			}
		})
	}
}
