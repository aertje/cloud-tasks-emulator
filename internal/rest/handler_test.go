package rest_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	cloudtasks "cloud.google.com/go/cloudtasks/apiv2"
	taskspb "cloud.google.com/go/cloudtasks/apiv2/cloudtaskspb"
	"github.com/aertje/cloud-tasks-emulator/v2/internal/rest"
	"github.com/aertje/cloud-tasks-emulator/v2/internal/server"
	"github.com/googleapis/gax-go/v2/apierror"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

const (
	parent    = "projects/test-project/locations/test-location"
	queueName = parent + "/queues/test-queue"
)

// startREST serves the REST API of a fresh emulator on an ephemeral port and
// returns its base URL. Teardown is registered with t.Cleanup.
func startREST(t *testing.T) string {
	t.Helper()

	logger := slog.New(slog.DiscardHandler)
	srv := server.NewServer(server.ServerOptions{Logger: logger})
	handler, err := rest.NewHandler(srv, logger)
	require.NoError(t, err)

	ts := httptest.NewServer(handler)
	t.Cleanup(func() {
		// Stop accepting requests first, then cancel the engine's goroutines.
		ts.Close()
		srv.Stop()
	})
	return ts.URL
}

// newRESTClient returns the official Cloud Tasks client speaking REST to the
// emulator at baseURL.
func newRESTClient(t *testing.T, baseURL string) *cloudtasks.Client {
	t.Helper()

	client, err := cloudtasks.NewRESTClient(context.Background(),
		option.WithEndpoint(baseURL),
		option.WithoutAuthentication(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	return client
}

// do sends one raw REST request and returns the status code and decoded JSON
// body, for the tests that pin down the wire format itself.
func do(t *testing.T, method, url, body string) (int, map[string]any) {
	t.Helper()

	req, err := http.NewRequestWithContext(context.Background(), method, url, strings.NewReader(body))
	require.NoError(t, err)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, "application/json", resp.Header.Get("Content-Type"))

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(raw, &decoded), "body is not a JSON object: %s", raw)
	return resp.StatusCode, decoded
}

func createQueue(t *testing.T, baseURL string) {
	t.Helper()
	status, body := do(t, http.MethodPost, baseURL+"/v2/"+parent+"/queues", `{"name":"`+queueName+`"}`)
	require.Equal(t, http.StatusOK, status, "create queue: %v", body)
}

// TestOfficialRESTClient drives the queue and task lifecycle through the
// official client's REST transport, proving the emulator is usable by a real
// REST client and not only by hand-written requests.
func TestOfficialRESTClient(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	client := newRESTClient(t, startREST(t))

	queue, err := client.CreateQueue(ctx, &taskspb.CreateQueueRequest{
		Parent: parent,
		Queue:  &taskspb.Queue{Name: queueName},
	})
	require.NoError(t, err)
	assert.Equal(t, queueName, queue.GetName())
	assert.Equal(t, taskspb.Queue_RUNNING, queue.GetState())

	// Pause the queue so the task below stays put instead of being dispatched.
	queue, err = client.PauseQueue(ctx, &taskspb.PauseQueueRequest{Name: queueName})
	require.NoError(t, err)
	assert.Equal(t, taskspb.Queue_PAUSED, queue.GetState())

	got, err := client.GetQueue(ctx, &taskspb.GetQueueRequest{Name: queueName})
	require.NoError(t, err)
	assert.Equal(t, taskspb.Queue_PAUSED, got.GetState())

	queues := client.ListQueues(ctx, &taskspb.ListQueuesRequest{Parent: parent})
	listedQueue, err := queues.Next()
	require.NoError(t, err)
	assert.Equal(t, queueName, listedQueue.GetName())
	_, err = queues.Next()
	assert.Equal(t, iterator.Done, err)

	// The body is a bytes field, so it exercises base64 transcoding both ways.
	body := []byte{0x00, 0xff, 'h', 'i'}
	created, err := client.CreateTask(ctx, &taskspb.CreateTaskRequest{
		Parent: queueName,
		Task: &taskspb.Task{
			MessageType: &taskspb.Task_HttpRequest{HttpRequest: &taskspb.HttpRequest{
				Url:     "http://localhost/unused",
				Headers: map[string]string{"X-Test": "value"},
				Body:    body,
			}},
		},
		ResponseView: taskspb.Task_FULL,
	})
	require.NoError(t, err)
	assert.Equal(t, body, created.GetHttpRequest().GetBody())
	assert.Equal(t, "value", created.GetHttpRequest().GetHeaders()["X-Test"])

	// responseView travels as a query parameter on GET.
	full, err := client.GetTask(ctx, &taskspb.GetTaskRequest{Name: created.GetName(), ResponseView: taskspb.Task_FULL})
	require.NoError(t, err)
	assert.Equal(t, body, full.GetHttpRequest().GetBody())

	basic, err := client.GetTask(ctx, &taskspb.GetTaskRequest{Name: created.GetName()})
	require.NoError(t, err)
	assert.Empty(t, basic.GetHttpRequest().GetBody(), "BASIC view withholds the body")

	tasks := client.ListTasks(ctx, &taskspb.ListTasksRequest{Parent: queueName})
	listedTask, err := tasks.Next()
	require.NoError(t, err)
	assert.Equal(t, created.GetName(), listedTask.GetName())

	require.NoError(t, client.DeleteTask(ctx, &taskspb.DeleteTaskRequest{Name: created.GetName()}))

	_, err = client.GetTask(ctx, &taskspb.GetTaskRequest{Name: created.GetName()})
	requireAPIError(t, err, http.StatusNotFound, codes.NotFound)

	queue, err = client.ResumeQueue(ctx, &taskspb.ResumeQueueRequest{Name: queueName})
	require.NoError(t, err)
	assert.Equal(t, taskspb.Queue_RUNNING, queue.GetState())

	_, err = client.PurgeQueue(ctx, &taskspb.PurgeQueueRequest{Name: queueName})
	require.NoError(t, err)

	require.NoError(t, client.DeleteQueue(ctx, &taskspb.DeleteQueueRequest{Name: queueName}))
}

// TestOfficialRESTClientErrors checks that the official client recovers the
// status, message and details from the emulator's REST error responses.
func TestOfficialRESTClientErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	client := newRESTClient(t, startREST(t))

	_, err := client.GetQueue(ctx, &taskspb.GetQueueRequest{Name: queueName})
	apiErr := requireAPIError(t, err, http.StatusNotFound, codes.NotFound)
	assert.Contains(t, apiErr.GRPCStatus().Message(), "Queue does not exist")

	queueReq := &taskspb.CreateQueueRequest{Parent: parent, Queue: &taskspb.Queue{Name: queueName}}
	_, err = client.CreateQueue(ctx, queueReq)
	require.NoError(t, err)
	_, err = client.CreateQueue(ctx, queueReq)
	// The client derives the gRPC code from the HTTP status alone, and it maps
	// 409 to Aborted; the AlreadyExists status is only in the response body.
	requireAPIError(t, err, http.StatusConflict, codes.Aborted)

	// An invalid task ID is rejected with a Help detail attached.
	_, err = client.CreateTask(ctx, &taskspb.CreateTaskRequest{
		Parent: queueName,
		Task: &taskspb.Task{
			Name:        queueName + "/tasks/not a valid id",
			MessageType: &taskspb.Task_HttpRequest{HttpRequest: &taskspb.HttpRequest{Url: "http://localhost/unused"}},
		},
	})
	apiErr = requireAPIError(t, err, http.StatusBadRequest, codes.InvalidArgument)
	help := apiErr.Details().Help
	require.NotNil(t, help, "Help detail survives the REST round trip")
	require.Len(t, help.GetLinks(), 1)
	assert.Equal(t, "Definition of task ID", help.GetLinks()[0].GetDescription())

	// RPCs the emulator does not implement still route, and report it.
	_, err = client.UpdateQueue(ctx, &taskspb.UpdateQueueRequest{
		Queue:      &taskspb.Queue{Name: queueName},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"rate_limits"}},
	})
	requireAPIError(t, err, http.StatusNotImplemented, codes.Unimplemented)
}

// requireAPIError asserts err is an API error carrying the given HTTP status
// and the gRPC code the client derives from it.
func requireAPIError(t *testing.T, err error, wantHTTP int, wantCode codes.Code) *apierror.APIError {
	t.Helper()

	var apiErr *apierror.APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, wantHTTP, apiErr.HTTPCode())
	assert.Equal(t, wantCode, apiErr.GRPCStatus().Code())
	return apiErr
}

// TestResponseOmitsDefaultValues pins the production convention that fields
// holding their default value are left out of the response.
func TestResponseOmitsDefaultValues(t *testing.T) {
	t.Parallel()
	baseURL := startREST(t)
	createQueue(t, baseURL)

	// Scheduled an hour out, so the task is not dispatched during the test.
	scheduleTime := time.Now().Add(time.Hour).UTC().Truncate(time.Second).Format(time.RFC3339)
	status, task := do(t, http.MethodPost, baseURL+"/v2/"+queueName+"/tasks",
		`{"task":{"scheduleTime":"`+scheduleTime+`","httpRequest":{"url":"http://localhost/unused"}}}`)
	require.Equal(t, http.StatusOK, status, "%v", task)

	assert.Equal(t, scheduleTime, task["scheduleTime"])
	assert.Equal(t, "BASIC", task["view"], "enums are rendered by name")
	assert.NotContains(t, task, "dispatchCount", "zero counters are omitted")
	assert.NotContains(t, task, "firstAttempt", "unset messages are omitted")

	status, empty := do(t, http.MethodDelete, baseURL+"/v2/"+task["name"].(string), "")
	assert.Equal(t, http.StatusOK, status)
	assert.Empty(t, empty, "an empty response is an empty JSON object")
}

// TestErrorEnvelope pins the wire format of an error: Google's envelope, with
// the HTTP status as the code and the google.rpc.Code name as the status.
func TestErrorEnvelope(t *testing.T) {
	t.Parallel()
	baseURL := startREST(t)
	createQueue(t, baseURL)

	status, body := do(t, http.MethodPost, baseURL+"/v2/"+queueName+"/tasks",
		`{"task":{"name":"`+queueName+`/tasks/not a valid id","httpRequest":{"url":"http://localhost/unused"}}}`)

	assert.Equal(t, http.StatusBadRequest, status)
	assert.Equal(t, map[string]any{
		"error": map[string]any{
			"code":    float64(http.StatusBadRequest),
			"message": `Task ID "not a valid id" can contain only letters ([A-Za-z]), numbers ([0-9]), hyphens (-), or underscores (_). Task ID must between 1 and 500 characters.`,
			"status":  "INVALID_ARGUMENT",
			"details": []any{
				map[string]any{
					"@type": "type.googleapis.com/google.rpc.Help",
					"links": []any{
						map[string]any{
							"description": "Definition of task ID",
							"url":         "https://cloud.google.com/tasks/docs/reference/rest/v2/projects.locations.queues.tasks#Task.FIELDS.name",
						},
					},
				},
			},
		},
	}, body)
}

// TestRequestErrors covers requests rejected before they reach the service.
func TestRequestErrors(t *testing.T) {
	t.Parallel()
	baseURL := startREST(t)
	createQueue(t, baseURL)

	cases := []struct {
		name       string
		method     string
		path       string
		body       string
		wantHTTP   int
		wantStatus string
	}{
		{
			name:       "unknown field",
			method:     http.MethodPost,
			path:       "/v2/" + queueName + "/tasks",
			body:       `{"task":{"httpRequest":{"url":"http://localhost/unused"}},"bogus":true}`,
			wantHTTP:   http.StatusBadRequest,
			wantStatus: "INVALID_ARGUMENT",
		},
		{
			name:       "malformed JSON",
			method:     http.MethodPost,
			path:       "/v2/" + queueName + "/tasks",
			body:       `{"task":`,
			wantHTTP:   http.StatusBadRequest,
			wantStatus: "INVALID_ARGUMENT",
		},
		{
			name:       "invalid enum query parameter",
			method:     http.MethodGet,
			path:       "/v2/" + queueName + "/tasks?responseView=NOPE",
			wantHTTP:   http.StatusBadRequest,
			wantStatus: "INVALID_ARGUMENT",
		},
		{
			name:       "unknown path",
			method:     http.MethodGet,
			path:       "/v2/" + parent + "/nothing",
			wantHTTP:   http.StatusNotFound,
			wantStatus: "NOT_FOUND",
		},
		{
			name:       "method not allowed",
			method:     http.MethodPut,
			path:       "/v2/" + queueName,
			wantHTTP:   http.StatusMethodNotAllowed,
			wantStatus: "UNIMPLEMENTED",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			status, body := do(t, tc.method, baseURL+tc.path, tc.body)

			assert.Equal(t, tc.wantHTTP, status)
			errBody, ok := body["error"].(map[string]any)
			require.True(t, ok, "missing error envelope: %v", body)
			assert.Equal(t, float64(tc.wantHTTP), errBody["code"])
			assert.Equal(t, tc.wantStatus, errBody["status"])
			assert.NotEmpty(t, errBody["message"])
		})
	}
}

// TestSystemQueryParameters checks that the system parameters Google clients
// add to every request are accepted, including the raw ';' in "$alt".
func TestSystemQueryParameters(t *testing.T) {
	t.Parallel()
	baseURL := startREST(t)
	createQueue(t, baseURL)

	status, body := do(t, http.MethodGet,
		baseURL+"/v2/"+queueName+"?$alt=json;enum-encoding=int&prettyPrint=false&key=unused", "")

	assert.Equal(t, http.StatusOK, status, "%v", body)
	assert.Equal(t, queueName, body["name"])
}
