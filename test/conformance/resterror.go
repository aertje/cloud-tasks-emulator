package conformance

import (
	"encoding/json"
	"errors"

	"google.golang.org/api/googleapi"
	"google.golang.org/genproto/googleapis/rpc/code"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/anypb"
)

// statusOf recovers the status an RPC failed with, whichever transport the
// client used, so one golden can hold both to the same codes, messages and
// details.
//
// Over gRPC the error carries the status directly. Over REST the client only
// derives a gRPC code from the HTTP status, which is lossy (400 covers both
// InvalidArgument and FailedPrecondition, 409 both AlreadyExists and Aborted)
// and drops the details, so the status is read from the response body instead.
func statusOf(err error) *status.Status {
	var httpErr *googleapi.Error
	if errors.As(err, &httpErr) {
		if st, ok := statusFromRESTBody([]byte(httpErr.Body)); ok {
			return st
		}
	}
	st, _ := status.FromError(err)
	return st
}

// statusFromRESTBody decodes the envelope Google APIs wrap REST errors in:
//
//	{"error": {"code": 404, "message": "...", "status": "NOT_FOUND", "details": [...]}}
//
// It reports false if body is not such an envelope, e.g. an error page from a
// proxy in front of the API.
func statusFromRESTBody(body []byte) (*status.Status, bool) {
	var envelope struct {
		Error *struct {
			Message string            `json:"message"`
			Status  string            `json:"status"`
			Details []json.RawMessage `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil || envelope.Error == nil {
		return nil, false
	}

	// "status" is the google.rpc.Code enum name, which shares its numbering
	// with the gRPC codes.
	number, ok := code.Code_value[envelope.Error.Status]
	if !ok {
		return nil, false
	}

	st := &spb.Status{Code: number, Message: envelope.Error.Message}
	for _, raw := range envelope.Error.Details {
		detail := &anypb.Any{}
		if err := protojson.Unmarshal(raw, detail); err != nil {
			return nil, false
		}
		st.Details = append(st.Details, detail)
	}
	return status.FromProto(st), true
}
