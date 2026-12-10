package clienterror

import (
	"errors"
	"net/http"
	"strings"
)

// googleEntityNotFoundMessage is the text of Google's generic RPC NOT_FOUND
// error. Cloud Code (Antigravity), Gemini and Vertex send it as
// {"error":{"code":404,"message":"Requested entity was not found.","status":"NOT_FOUND"}}.
const googleEntityNotFoundMessage = "requested entity was not found"

// IsGoogleEntityNotFound reports Google's generic 404 NOT_FOUND, which names no
// model (FLT-570). It is not evidence that the credential lacks the model: on
// 2026-12-10 Antigravity returned it for one gemini-4-neon-high turn while the
// same variant served the turns around it, so it must not start a model or
// credential cooldown. It is not a request fault either: Google has also sent it
// when one account lacked a model another account has, so the request still
// falls through to the next credential.
func IsGoogleEntityNotFound(status int, err error) bool {
	if err == nil {
		return false
	}
	if status <= 0 {
		status = HTTPStatusFromError(err)
	}
	if status != http.StatusNotFound {
		return false
	}
	if hasGoogleEntityNotFoundText(err.Error()) {
		return true
	}
	type responseBodyProvider interface {
		ResponseBody() []byte
	}
	var responseBody responseBodyProvider
	if errors.As(err, &responseBody) && responseBody != nil {
		return hasGoogleEntityNotFoundText(string(responseBody.ResponseBody()))
	}
	return false
}

func hasGoogleEntityNotFoundText(text string) bool {
	return strings.Contains(strings.ToLower(text), googleEntityNotFoundMessage)
}
