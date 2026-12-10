package gateway

import (
	"bytes"
	"encoding/json"
	"maps"
	"mime"
	"net/http"
	"net/url"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/yetone/magpie/internal/access"
	"github.com/yetone/magpie/internal/provider"
)

// A gateway key may give models names of its own (access.Key.Aliases,
// tsingchao on X): /v1/models lists the name where the model was, and a
// request that asks by the name is the request for the model. The
// path rewrite happens in identifyCaller; JSON bodies are rewritten after
// caller admission by aliasBodies. This covers a Gemini call's model in its path,
// and /v1/models/<name>. Every route after it, and every check of the
// key's models, sees the real model, so the models the key may use hold
// the name as they hold the model. Replies say the real model.

// maxAliasBody is the largest JSON body read to find its model: a larger
// one goes on as it came, which asks the model by its real id only.
const maxAliasBody = 32 << 20

// aliasRequest is r with the model a key's name stands for in the model's
// place for path-based models. JSON bodies are handled by aliasBodies after
// caller admission, before history expansion and budgets.
func aliasRequest(r *http.Request, who access.Identity) *http.Request {
	if len(who.Aliases) == 0 {
		return r
	}
	switch r.Method {
	case http.MethodGet:
		if id, ok := strings.CutPrefix(r.URL.Path, "/v1/models/"); ok {
			if real, ok := who.AliasFor(id); ok {
				return withPath(r, "/v1/models/"+real)
			}
		}
	case http.MethodPost, http.MethodPut, http.MethodPatch:
		if call, ok := strings.CutPrefix(r.URL.Path, "/v1beta/models/"); ok {
			if i := strings.LastIndex(call, ":"); i > 0 {
				if real, ok := who.AliasFor(call[:i]); ok {
					return withPath(r, "/v1beta/models/"+real+call[i:])
				}
			}
			return r
		}
	}
	return r
}

// publicAliases is who with each name that stands for a found group
// standing for it as it is listed, auto/<model>. The model picker gives
// a found group by the id magpie keeps it by, group/auto-<slug>, which no
// list or model URL shows, so a name for it (anthropic/claude-opus-5.5,
// randymjones on X) was listed nowhere and the group kept its auto/ id. A
// request by either id reaches the group (validateModel), so the name
// keeps its model; what the key keeps is left as it was saved.
func publicAliases(who access.Identity) access.Identity {
	var spell func(string) string
	var out map[string]string
	for name, target := range who.Aliases {
		if !strings.HasPrefix(target, provider.AutoPrefix) && !strings.HasPrefix(target, provider.GroupPrefix+"auto-") {
			continue
		}
		if spell == nil {
			if spell = provider.PublicRefs(); spell == nil {
				return who // no found group is listed by auto/<model>
			}
		}
		if pub := spell(target); pub != target {
			if out == nil {
				out = maps.Clone(who.Aliases)
			}
			out[name] = pub
		}
	}
	if out != nil {
		who.Aliases = out
	}
	return who
}

func withPath(r *http.Request, path string) *http.Request {
	u := url.URL{}
	if r.URL != nil {
		u = *r.URL
	}
	u.Path, u.RawPath = path, ""
	r = r.Clone(r.Context())
	r.URL = &u
	return r
}

// aliasBodies shares the admitted decoded body with subsequent readers. Path
// aliases already ran before routing; uploads and non-JSON forms stay untouched.
func (s *Server) aliasBodies(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		who := access.Caller(r.Context())
		if len(who.Aliases) == 0 || r.Body == nil || r.Body == http.NoBody ||
			(r.Method != http.MethodPost && r.Method != http.MethodPut && r.Method != http.MethodPatch) ||
			strings.HasPrefix(r.URL.Path, "/v1beta/models/") {
			next.ServeHTTP(w, r)
			return
		}
		if mt, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); mt != "" && !strings.HasSuffix(mt, "json") {
			next.ServeHTTP(w, r)
			return
		}
		limits := s.requestLimits
		if strings.HasPrefix(r.URL.Path, CodexPath+"/") {
			limits.body = s.codexLimitOf()
		}
		body, status, err := readBoundedRequestBody(w, r, limits)
		if err != nil {
			writeError(w, protoOfPath(r.URL.Path), status, err.Error())
			return
		}
		if len(body) <= maxAliasBody {
			var model struct {
				Model string `json:"model"`
			}
			err := decodeJSON(body, &model)
			if real, ok := who.AliasFor(model.Model); err == nil && ok {
				// A replacement model can be longer than the alias. Charge its
				// exact JSON spelling before allocating its replacement.
				name, _ := json.Marshal(real)
				field := gjson.GetBytes(body, "model")
				start, end := field.Index, field.Index+len(field.Raw)
				if field.Type != gjson.String || start <= 0 {
					// JSON struct decoding also accepts "Model". Add the
					// canonical field without re-encoding the other values.
					start = bytes.LastIndexByte(body, '}')
					end = start
					name = append([]byte(`,"model":`), name...)
				}
				n := int64(len(body) - (end - start) + len(name))
				most := limits.body
				if most <= 0 {
					most = defaultBodyLimit
				}
				if n > most {
					writeError(w, protoOfPath(r.URL.Path), http.StatusRequestEntityTooLarge, overLimit(most).Error())
					return
				}
				if err := bodyRoom.grow(bodyRoomContext(r.Context()), n); err != nil {
					writeError(w, protoOfPath(r.URL.Path), http.StatusServiceUnavailable, err.Error())
					return
				}
				replacement := make([]byte, 0, int(n))
				replacement = append(replacement, body[:start]...)
				replacement = append(replacement, name...)
				replacement = append(replacement, body[end:]...)
				keepRequestBody(r, replacement)
			}
		}
		next.ServeHTTP(w, r)
	})
}

// aliasNames puts the names a key gives models where the models were in a
// list /v1/models gives it.
func aliasNames(r *http.Request, data []map[string]any) {
	who := access.Caller(r.Context())
	if len(who.Aliases) == 0 {
		return
	}
	for _, m := range data {
		if id, _ := m["id"].(string); id != "" {
			if name, ok := who.AliasOf(id); ok {
				m["id"] = name
			}
		}
	}
}
