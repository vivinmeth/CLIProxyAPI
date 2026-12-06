package api

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/api/middleware"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	log "github.com/sirupsen/logrus"
)

// tmxHelloPath is the liveness probe Claude Code sends to its base URL at every process start
// (a fire-and-forget HEAD, like api.anthropic.com's). Unanswered it was a 404 and a WARN line,
// about 1,100 a day (FLT-382).
const tmxHelloPath = "/api/hello"

// registerTMXHelloRoutes answers HEAD and GET /api/hello with 204: no body, no auth (the probe
// carries no key), no request-log line and no archive capture, since it is not model traffic.
func (s *Server) registerTMXHelloRoutes() {
	hello := func(c *gin.Context) {
		logging.SkipGinRequestLogging(c)
		log.Debugf("tmx hello probe: %s %s", c.Request.Method, tmxHelloPath)
		c.Status(http.StatusNoContent)
	}
	s.engine.HEAD(tmxHelloPath, middleware.TMXSkipCapture, hello)
	s.engine.GET(tmxHelloPath, middleware.TMXSkipCapture, hello)
}
