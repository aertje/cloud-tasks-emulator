// Package rest serves the Cloud Tasks v2 REST API (HTTP/JSON) on top of the
// emulator's gRPC service implementation.
//
// The URL routing and the JSON <-> proto transcoding come from grpc-gateway
// handlers generated from the google.api.http annotations in the Cloud Tasks
// protos (see the cloudtaskspb subpackage). This package configures them to
// behave like the production REST endpoint: Google's JSON conventions and
// Google's error envelope.
//
// The generated handlers are pinned to one revision of the googleapis protos.
// They reference the request types and service interface of the
// cloud.google.com/go/cloudtasks module, so regenerating from a newer proto
// revision may first need that module upgraded to a release that includes the
// same RPCs.
package rest

//go:generate buf generate https://github.com/googleapis/googleapis.git#ref=b958589b4265234f5052c120077ca729f9e372e7,depth=1 --path google/cloud/tasks/v2/cloudtasks.proto

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	gateway "github.com/aertje/cloud-tasks-emulator/v2/internal/rest/cloudtaskspb"

	taskspb "cloud.google.com/go/cloudtasks/apiv2/cloudtaskspb"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/genproto/googleapis/rpc/code"
	_ "google.golang.org/genproto/googleapis/rpc/errdetails" // register error-detail protos so they marshal to JSON
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

// NewHandler returns an http.Handler that serves the Cloud Tasks v2 REST API by
// calling srv in-process: requests never pass through a gRPC connection, so no
// gRPC server needs to be running and gRPC interceptors do not apply.
//
// Diagnostics that cannot be reported to the client (a response that fails to
// encode) go to logger.
func NewHandler(srv taskspb.CloudTasksServer, logger *slog.Logger) (http.Handler, error) {
	h := &errorWriter{logger: logger}

	mux := runtime.NewServeMux(
		runtime.WithMarshalerOption(runtime.MIMEWildcard, &runtime.JSONPb{
			// Production omits fields holding their default value, where the
			// gateway would emit them by default.
			MarshalOptions: protojson.MarshalOptions{EmitUnpopulated: false},
			// Production rejects unknown fields with InvalidArgument, where the
			// gateway would drop them by default. Failing loudly also surfaces
			// typos in hand-written request bodies.
			UnmarshalOptions: protojson.UnmarshalOptions{DiscardUnknown: false},
		}),
		// Percent-decode path parameters the way Google's own transcoder does.
		runtime.WithUnescapingMode(runtime.UnescapingModeAllExceptReserved),
		runtime.WithErrorHandler(h.handleError),
		runtime.WithRoutingErrorHandler(h.handleRoutingError),
	)

	// The context is only used to tear down client connections, of which the
	// in-process registration has none.
	if err := gateway.RegisterCloudTasksHandlerServer(context.Background(), mux, srv); err != nil {
		return nil, fmt.Errorf("registering Cloud Tasks REST handlers: %w", err)
	}

	// Google's endpoint accepts a raw ';' inside a query value, which its own
	// client libraries send as "$alt=json;enum-encoding=int". net/http rejects
	// it unless the handler opts in to treating it as a parameter separator,
	// which leaves the trailing part as an unknown parameter the gateway
	// ignores.
	return http.AllowQuerySemicolons(mux), nil
}

// errorBody is the envelope Google APIs wrap REST errors in. REST clients,
// including the official client libraries, parse it to recover the status.
type errorBody struct {
	Error errorStatus `json:"error"`
}

type errorStatus struct {
	// Code is the HTTP status code, not the gRPC one.
	Code int `json:"code"`
	// Message is the developer-facing error message.
	Message string `json:"message"`
	// Status is the google.rpc.Code enum name, e.g. "NOT_FOUND".
	Status string `json:"status"`
	// Details holds the google.rpc.Status details, each as a JSON object
	// carrying its "@type".
	Details []json.RawMessage `json:"details,omitempty"`
}

// errorWriter renders gateway errors in Google's envelope.
type errorWriter struct {
	logger *slog.Logger
}

// handleError renders an error returned by the service, or raised by the
// gateway while decoding the request.
func (h *errorWriter) handleError(ctx context.Context, _ *runtime.ServeMux, _ runtime.Marshaler, w http.ResponseWriter, _ *http.Request, err error) {
	// The gateway uses HTTPStatusError to pin an HTTP status that differs from
	// the one the wrapped gRPC code maps to.
	var pinned *runtime.HTTPStatusError
	if errors.As(err, &pinned) {
		err = pinned.Err
	}

	st := status.Convert(err)
	httpStatus := runtime.HTTPStatusFromCode(st.Code())
	if pinned != nil {
		httpStatus = pinned.HTTPStatus
	}

	var details []json.RawMessage
	for _, detail := range st.Proto().GetDetails() {
		raw, err := protojson.Marshal(detail)
		if err != nil {
			// Only possible for a detail type missing from the proto registry.
			// The rest of the error is still worth returning.
			h.logger.ErrorContext(ctx, "dropping REST error detail that failed to encode", "type", detail.GetTypeUrl(), "err", err)
			continue
		}
		details = append(details, raw)
	}

	h.write(ctx, w, httpStatus, st.Code(), st.Message(), details)
}

// handleRoutingError renders a request the gateway could not route. It keeps
// the HTTP status the gateway chose, where the gateway's default handler would
// translate it through a gRPC code and turn 405 into 501.
func (h *errorWriter) handleRoutingError(ctx context.Context, _ *runtime.ServeMux, _ runtime.Marshaler, w http.ResponseWriter, _ *http.Request, httpStatus int) {
	grpcCode := codes.Internal
	switch httpStatus {
	case http.StatusBadRequest:
		grpcCode = codes.InvalidArgument
	case http.StatusNotFound:
		grpcCode = codes.NotFound
	case http.StatusMethodNotAllowed:
		grpcCode = codes.Unimplemented
	}
	h.write(ctx, w, httpStatus, grpcCode, http.StatusText(httpStatus), nil)
}

func (h *errorWriter) write(ctx context.Context, w http.ResponseWriter, httpStatus int, grpcCode codes.Code, message string, details []json.RawMessage) {
	body, err := json.Marshal(errorBody{Error: errorStatus{
		Code:    httpStatus,
		Message: message,
		// gRPC codes share their numbering with google.rpc.Code, whose enum
		// names are the upper-snake-case form REST uses.
		Status:  code.Code(grpcCode).String(),
		Details: details,
	}})
	if err != nil {
		h.logger.ErrorContext(ctx, "failed to encode REST error response", "err", err)
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(httpStatus)
	if _, err := w.Write(body); err != nil {
		h.logger.ErrorContext(ctx, "failed to write REST error response", "err", err)
	}
}
