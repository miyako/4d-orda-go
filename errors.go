package orda

import (
	"errors"
	"fmt"
	"strings"
)

// Kinds of failure, for use with errors.Is. Every failure reported by the server also matches ErrServer.
var (
	ErrUsage        = errors.New("orda: invalid use")                           // the call was wrong; nothing was sent
	ErrNotSupported = errors.New("orda: not supported by 4D's REST server")     // also matches ErrUsage
	ErrNetwork      = errors.New("orda: no usable response")                    // a write may or may not have been applied
	ErrServer       = errors.New("orda: server error")                          //
	ErrAuth         = errors.New("orda: not logged in, or missing a privilege") // 401
	ErrNoLicense    = errors.New("orda: no free session or licence")            // 402
	ErrStale        = errors.New("orda: entity was changed by someone else")    // optimistic lock
	ErrLocked       = errors.New("orda: entity is locked by another session")   //
)

// ServerMessage is one entry of 4D's __ERROR list.
type ServerMessage struct {
	Message   string
	Component string
	Code      int64
}

// Error is a failure reported by the server. Use errors.Is with the Err values to classify it.
type Error struct {
	Message    string
	HTTPStatus int
	Code       int64 // the first 4D error code, or 0
	Errors     []ServerMessage
	Payload    any // the decoded response
	kind       error
}

func (e *Error) Error() string { return fmt.Sprintf("orda: %s (HTTP %d)", e.Message, e.HTTPStatus) }
func (e *Error) Is(target error) bool {
	return target == e.kind || target == ErrServer
}

func usage(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrUsage, fmt.Sprintf(format, args...))
}

// check reports a failure held in a response. An HTTP 200 can still carry __ERROR.
func check(status int, body any) error {
	items := []any{body}
	if list, ok := body.([]any); ok {
		items = list
	} else if obj, ok := body.(map[string]any); ok {
		if list, ok := obj["__ENTITIES"].([]any); ok {
			items = append(items, list...)
		}
	}
	for _, it := range items {
		obj, ok := it.(map[string]any)
		if !ok {
			continue
		}
		e := &Error{HTTPStatus: status, Payload: body, kind: ErrServer}
		var texts []string
		stale := false
		if list, ok := obj["__ERROR"].([]any); ok {
			for _, x := range list {
				m, _ := x.(map[string]any)
				msg := ServerMessage{Message: str(m["message"]), Component: str(m["componentSignature"]), Code: integer(m["errCode"])}
				e.Errors = append(e.Errors, msg)
				texts = append(texts, msg.Message)
				stale = stale || msg.Code == 1263
			}
		}
		st, _ := obj["__STATUS"].(map[string]any)
		code := integer(st["status"])
		if len(e.Errors) == 0 {
			success, given := st["success"].(bool)
			if _, hasStatus := st["status"]; success || (!given && !hasStatus) {
				continue
			}
		} else {
			e.Code = e.Errors[0].Code
		}
		switch {
		case stale || code == 2:
			e.kind = ErrStale
		case code == 3:
			e.kind = ErrLocked
		case status == 401:
			e.kind = ErrAuth
		case status == 402:
			e.kind = ErrNoLicense
		}
		if e.Message = strings.Join(texts, "; "); e.Message == "" {
			if e.Message = str(st["statusText"]); e.Message == "" {
				e.Message = "4D error"
			}
		}
		return e
	}
	if status != 200 {
		kind := map[int]error{401: ErrAuth, 402: ErrNoLicense}[status]
		if kind == nil {
			kind = ErrServer
		}
		return &Error{Message: "request refused", HTTPStatus: status, Payload: body, kind: kind}
	}
	return nil
}
