// 职责: 定义请求与执行载荷的显式持久化状态、读取结果分类以及结构化错误日志。
// 关联文件:
//
//	internal/server/biz/request.go
//	internal/server/gql/request_payload.graphql
//	internal/server/gc/gc_bodies.go
//
// 遵循的 Rules:
//
//	.agents/rules/go-general.md
//	.agents/rules/ent-graphql.md
//
// 注意事项:
//
//	历史行的 *_storage_state 为 NULL，映射为 UNKNOWN 并保留兼容读取路径，不做回填。
//	外置存储失败时只记录结构化日志，不把凭据、存储地址或原始上游错误写入数据库或 GraphQL。

package biz

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"

	"github.com/looplj/axonhub/internal/authz"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/datastorage"
	"github.com/looplj/axonhub/internal/ent/request"
	"github.com/looplj/axonhub/internal/ent/requestexecution"
	"github.com/looplj/axonhub/internal/log"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/pkg/xjson"
	"github.com/looplj/axonhub/llm"
)

// PayloadStorageState represents how a request or execution payload was persisted.
type PayloadStorageState string

const (
	PayloadStorageStateDatabase        PayloadStorageState = "DATABASE"
	PayloadStorageStateExternalPending PayloadStorageState = "EXTERNAL_PENDING"
	PayloadStorageStateExternal        PayloadStorageState = "EXTERNAL"
	PayloadStorageStateWriteFailed     PayloadStorageState = "WRITE_FAILED"
	PayloadStorageStateNotStored       PayloadStorageState = "NOT_STORED"
	PayloadStorageStateCleared         PayloadStorageState = "CLEARED"
	PayloadStorageStateUnknown         PayloadStorageState = "UNKNOWN"
)

// PayloadLoadState represents the outcome of reading a request or execution payload.
type PayloadLoadState string

const (
	PayloadLoadStateLoaded             PayloadLoadState = "LOADED"
	PayloadLoadStateEmpty              PayloadLoadState = "EMPTY"
	PayloadLoadStatePending            PayloadLoadState = "PENDING"
	PayloadLoadStateNotStored          PayloadLoadState = "NOT_STORED"
	PayloadLoadStateWriteFailed        PayloadLoadState = "WRITE_FAILED"
	PayloadLoadStateCleared            PayloadLoadState = "CLEARED"
	PayloadLoadStateNotFound           PayloadLoadState = "NOT_FOUND"
	PayloadLoadStateStorageUnavailable PayloadLoadState = "STORAGE_UNAVAILABLE"
	PayloadLoadStateReadFailed         PayloadLoadState = "READ_FAILED"
	PayloadLoadStateInvalidData        PayloadLoadState = "INVALID_DATA"
	PayloadLoadStateUnknown            PayloadLoadState = "UNKNOWN"
)

// PayloadLoadResult holds a loaded payload alongside its explicit storage and load states.
type PayloadLoadResult[T any] struct {
	Data         T
	StorageState PayloadStorageState
	LoadState    PayloadLoadState
}

// JSONPayload is the GraphQL representation of a JSON payload and its persistence/load state.
type JSONPayload struct {
	StorageState PayloadStorageState    `json:"storageState"`
	LoadState    PayloadLoadState       `json:"loadState"`
	Data         objects.JSONRawMessage `json:"data,omitempty"`
}

// JSONChunksPayload is the GraphQL representation of streaming response chunks and their state.
type JSONChunksPayload struct {
	StorageState PayloadStorageState      `json:"storageState"`
	LoadState    PayloadLoadState         `json:"loadState"`
	Data         []objects.JSONRawMessage `json:"data"`
}

// RequestPayloads bundles all payload states for a Request or RequestExecution.
type RequestPayloads struct {
	RequestBody    *JSONPayload       `json:"requestBody"`
	ResponseBody   *JSONPayload       `json:"responseBody"`
	ResponseChunks *JSONChunksPayload `json:"responseChunks"`
}

type payloadLogMeta struct {
	payloadType   string
	requestID     int
	executionID   int
	dataStorageID int
}

func (r PayloadLoadResult[T]) storageError(payloadName string) error {
	switch r.LoadState {
	case PayloadLoadStateStorageUnavailable,
		PayloadLoadStateReadFailed,
		PayloadLoadStateNotFound,
		PayloadLoadStateInvalidData,
		PayloadLoadStateWriteFailed:
		return fmt.Errorf("%s payload unavailable (storage_state=%s, load_state=%s)", payloadName, r.StorageState, r.LoadState)
	default:
		return nil
	}
}

func payloadStorageErrorCategory(err error) string {
	if err == nil {
		return "none"
	}

	switch {
	case errors.Is(err, os.ErrNotExist), errors.Is(err, fs.ErrNotExist):
		return "not_found"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case ent.IsNotFound(err):
		return "storage_not_found"
	default:
		return "io_error"
	}
}

func logPayloadStorageFailure(ctx context.Context, msg string, meta payloadLogMeta, err error) {
	fields := []log.Field{
		log.String("payload_type", meta.payloadType),
		log.Int("data_storage_id", meta.dataStorageID),
		log.String("error_category", payloadStorageErrorCategory(err)),
	}
	if meta.requestID != 0 {
		fields = append(fields, log.Int("request_id", meta.requestID))
	}
	if meta.executionID != 0 {
		fields = append(fields, log.Int("execution_id", meta.executionID))
	}
	if err != nil {
		fields = append(fields, log.Cause(err))
	}

	log.Warn(ctx, msg, fields...)
}

func mapRawStorageState(raw string) PayloadStorageState {
	switch raw {
	case "database":
		return PayloadStorageStateDatabase
	case "external_pending":
		return PayloadStorageStateExternalPending
	case "external":
		return PayloadStorageStateExternal
	case "write_failed":
		return PayloadStorageStateWriteFailed
	case "not_stored":
		return PayloadStorageStateNotStored
	case "cleared":
		return PayloadStorageStateCleared
	default:
		return PayloadStorageStateUnknown
	}
}

func requestBodyStorageState(req *ent.Request) PayloadStorageState {
	if req == nil || req.RequestBodyStorageState == nil {
		return PayloadStorageStateUnknown
	}

	return mapRawStorageState(string(*req.RequestBodyStorageState))
}

func requestResponseBodyStorageState(req *ent.Request) PayloadStorageState {
	if req == nil || req.ResponseBodyStorageState == nil {
		return PayloadStorageStateUnknown
	}

	return mapRawStorageState(string(*req.ResponseBodyStorageState))
}

func requestResponseChunksStorageState(req *ent.Request) PayloadStorageState {
	if req == nil || req.ResponseChunksStorageState == nil {
		return PayloadStorageStateUnknown
	}

	return mapRawStorageState(string(*req.ResponseChunksStorageState))
}

func executionRequestBodyStorageState(exec *ent.RequestExecution) PayloadStorageState {
	if exec == nil || exec.RequestBodyStorageState == nil {
		return PayloadStorageStateUnknown
	}

	return mapRawStorageState(string(*exec.RequestBodyStorageState))
}

func executionResponseBodyStorageState(exec *ent.RequestExecution) PayloadStorageState {
	if exec == nil || exec.ResponseBodyStorageState == nil {
		return PayloadStorageStateUnknown
	}

	return mapRawStorageState(string(*exec.ResponseBodyStorageState))
}

func executionResponseChunksStorageState(exec *ent.RequestExecution) PayloadStorageState {
	if exec == nil || exec.ResponseChunksStorageState == nil {
		return PayloadStorageStateUnknown
	}

	return mapRawStorageState(string(*exec.ResponseChunksStorageState))
}

func toRequestChunksStorageState(state PayloadStorageState) (request.ResponseChunksStorageState, bool) {
	switch state {
	case PayloadStorageStateDatabase:
		return request.ResponseChunksStorageStateDatabase, true
	case PayloadStorageStateExternalPending:
		return request.ResponseChunksStorageStateExternalPending, true
	case PayloadStorageStateExternal:
		return request.ResponseChunksStorageStateExternal, true
	case PayloadStorageStateWriteFailed:
		return request.ResponseChunksStorageStateWriteFailed, true
	case PayloadStorageStateNotStored:
		return request.ResponseChunksStorageStateNotStored, true
	case PayloadStorageStateCleared:
		return request.ResponseChunksStorageStateCleared, true
	default:
		return "", false
	}
}

func toExecutionChunksStorageState(state PayloadStorageState) (requestexecution.ResponseChunksStorageState, bool) {
	switch state {
	case PayloadStorageStateDatabase:
		return requestexecution.ResponseChunksStorageStateDatabase, true
	case PayloadStorageStateExternalPending:
		return requestexecution.ResponseChunksStorageStateExternalPending, true
	case PayloadStorageStateExternal:
		return requestexecution.ResponseChunksStorageStateExternal, true
	case PayloadStorageStateWriteFailed:
		return requestexecution.ResponseChunksStorageStateWriteFailed, true
	case PayloadStorageStateNotStored:
		return requestexecution.ResponseChunksStorageStateNotStored, true
	case PayloadStorageStateCleared:
		return requestexecution.ResponseChunksStorageStateCleared, true
	default:
		return "", false
	}
}

func shortCircuitLoadState(state PayloadStorageState) (PayloadLoadState, bool) {
	switch state {
	case PayloadStorageStateNotStored:
		return PayloadLoadStateNotStored, true
	case PayloadStorageStateWriteFailed:
		return PayloadLoadStateWriteFailed, true
	case PayloadStorageStateCleared:
		return PayloadLoadStateCleared, true
	case PayloadStorageStateExternalPending:
		return PayloadLoadStatePending, true
	default:
		return "", false
	}
}

func isEmptyJSONPayload(data []byte) bool {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return true
	}

	var compact bytes.Buffer
	if err := json.Compact(&compact, trimmed); err != nil {
		return false
	}

	b := compact.Bytes()

	return bytes.Equal(b, []byte("{}")) || bytes.Equal(b, []byte("null")) || bytes.Equal(b, []byte("[]"))
}

func classifyJSONPayload(storageState PayloadStorageState, raw objects.JSONRawMessage, unknownWhenEmpty bool) PayloadLoadResult[objects.JSONRawMessage] {
	if len(bytes.TrimSpace(raw)) == 0 {
		if unknownWhenEmpty {
			return PayloadLoadResult[objects.JSONRawMessage]{
				Data:         xjson.EmptyJSONRawMessage,
				StorageState: storageState,
				LoadState:    PayloadLoadStateUnknown,
			}
		}

		return PayloadLoadResult[objects.JSONRawMessage]{
			Data:         xjson.EmptyJSONRawMessage,
			StorageState: storageState,
			LoadState:    PayloadLoadStateEmpty,
		}
	}

	if !json.Valid(raw) {
		return PayloadLoadResult[objects.JSONRawMessage]{
			StorageState: storageState,
			LoadState:    PayloadLoadStateInvalidData,
		}
	}

	if isEmptyJSONPayload(raw) {
		if unknownWhenEmpty {
			return PayloadLoadResult[objects.JSONRawMessage]{
				Data:         raw,
				StorageState: storageState,
				LoadState:    PayloadLoadStateUnknown,
			}
		}

		return PayloadLoadResult[objects.JSONRawMessage]{
			Data:         raw,
			StorageState: storageState,
			LoadState:    PayloadLoadStateEmpty,
		}
	}

	return PayloadLoadResult[objects.JSONRawMessage]{
		Data:         raw,
		StorageState: storageState,
		LoadState:    PayloadLoadStateLoaded,
	}
}

func classifyChunksPayload(storageState PayloadStorageState, chunks []objects.JSONRawMessage, unknownWhenEmpty bool) PayloadLoadResult[[]objects.JSONRawMessage] {
	if len(chunks) == 0 {
		if unknownWhenEmpty {
			return PayloadLoadResult[[]objects.JSONRawMessage]{
				Data:         []objects.JSONRawMessage{},
				StorageState: storageState,
				LoadState:    PayloadLoadStateUnknown,
			}
		}

		return PayloadLoadResult[[]objects.JSONRawMessage]{
			Data:         []objects.JSONRawMessage{},
			StorageState: storageState,
			LoadState:    PayloadLoadStateEmpty,
		}
	}

	for _, chunk := range chunks {
		if !json.Valid(chunk) {
			return PayloadLoadResult[[]objects.JSONRawMessage]{
				Data:         []objects.JSONRawMessage{},
				StorageState: storageState,
				LoadState:    PayloadLoadStateInvalidData,
			}
		}
	}

	return PayloadLoadResult[[]objects.JSONRawMessage]{
		Data:         chunks,
		StorageState: storageState,
		LoadState:    PayloadLoadStateLoaded,
	}
}

func (s *RequestService) getExternalDataStorageByID(ctx context.Context, dataStorageID int) (*ent.DataStorage, error) {
	if dataStorageID == 0 || s.DataStorageService == nil {
		return nil, &ent.NotFoundError{}
	}

	return authz.RunAsHost(ctx, s.entFromContext(ctx), "request-get-external-datastorage", func(hostCtx context.Context) (*ent.DataStorage, error) {
		return s.DataStorageService.GetDataStorageByID(hostCtx, dataStorageID)
	})
}

func (s *RequestService) loadExternalJSONPayload(
	ctx context.Context,
	storageState PayloadStorageState,
	dataStorageID int,
	key string,
	meta payloadLogMeta,
) PayloadLoadResult[objects.JSONRawMessage] {
	ds, err := s.getExternalDataStorageByID(ctx, dataStorageID)
	if err != nil || ds == nil || ds.Status != datastorage.StatusActive || ds.Primary {
		logPayloadStorageFailure(ctx, "External storage unavailable for payload", meta, err)

		return PayloadLoadResult[objects.JSONRawMessage]{
			StorageState: storageState,
			LoadState:    PayloadLoadStateStorageUnavailable,
		}
	}

	return s.readExternalJSONPayload(ctx, storageState, ds, key, meta)
}

func (s *RequestService) readExternalJSONPayload(
	ctx context.Context,
	storageState PayloadStorageState,
	ds *ent.DataStorage,
	key string,
	meta payloadLogMeta,
) PayloadLoadResult[objects.JSONRawMessage] {
	data, err := s.DataStorageService.LoadData(ctx, ds, key)
	if err != nil {
		loadState := PayloadLoadStateReadFailed
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, fs.ErrNotExist) {
			loadState = PayloadLoadStateNotFound
		}

		logPayloadStorageFailure(ctx, "Failed to read external payload", meta, err)

		return PayloadLoadResult[objects.JSONRawMessage]{
			StorageState: storageState,
			LoadState:    loadState,
		}
	}

	if !json.Valid(data) {
		logPayloadStorageFailure(ctx, "External payload contains invalid JSON", meta, nil)

		return PayloadLoadResult[objects.JSONRawMessage]{
			StorageState: storageState,
			LoadState:    PayloadLoadStateInvalidData,
		}
	}

	return classifyJSONPayload(storageState, objects.JSONRawMessage(data), false)
}

func (s *RequestService) loadExternalChunksPayload(
	ctx context.Context,
	storageState PayloadStorageState,
	dataStorageID int,
	key string,
	meta payloadLogMeta,
) PayloadLoadResult[[]objects.JSONRawMessage] {
	ds, err := s.getExternalDataStorageByID(ctx, dataStorageID)
	if err != nil || ds == nil || ds.Status != datastorage.StatusActive || ds.Primary {
		logPayloadStorageFailure(ctx, "External storage unavailable for response chunks", meta, err)

		return PayloadLoadResult[[]objects.JSONRawMessage]{
			Data:         []objects.JSONRawMessage{},
			StorageState: storageState,
			LoadState:    PayloadLoadStateStorageUnavailable,
		}
	}

	return s.readExternalChunksPayload(ctx, storageState, ds, key, meta)
}

func (s *RequestService) readExternalChunksPayload(
	ctx context.Context,
	storageState PayloadStorageState,
	ds *ent.DataStorage,
	key string,
	meta payloadLogMeta,
) PayloadLoadResult[[]objects.JSONRawMessage] {
	data, err := s.DataStorageService.LoadData(ctx, ds, key)
	if err != nil {
		loadState := PayloadLoadStateReadFailed
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, fs.ErrNotExist) {
			loadState = PayloadLoadStateNotFound
		}

		logPayloadStorageFailure(ctx, "Failed to read external response chunks", meta, err)

		return PayloadLoadResult[[]objects.JSONRawMessage]{
			Data:         []objects.JSONRawMessage{},
			StorageState: storageState,
			LoadState:    loadState,
		}
	}

	if !json.Valid(data) {
		logPayloadStorageFailure(ctx, "External response chunks contain invalid JSON", meta, nil)

		return PayloadLoadResult[[]objects.JSONRawMessage]{
			Data:         []objects.JSONRawMessage{},
			StorageState: storageState,
			LoadState:    PayloadLoadStateInvalidData,
		}
	}

	var chunks []objects.JSONRawMessage
	if err := json.Unmarshal(data, &chunks); err != nil {
		logPayloadStorageFailure(ctx, "Failed to unmarshal external response chunks", meta, err)

		return PayloadLoadResult[[]objects.JSONRawMessage]{
			Data:         []objects.JSONRawMessage{},
			StorageState: storageState,
			LoadState:    PayloadLoadStateInvalidData,
		}
	}

	return classifyChunksPayload(storageState, chunks, false)
}

// LoadRequestBodyResult returns the request body together with explicit storage and load states.
func (s *RequestService) LoadRequestBodyResult(ctx context.Context, req *ent.Request) PayloadLoadResult[objects.JSONRawMessage] {
	if req == nil {
		return PayloadLoadResult[objects.JSONRawMessage]{
			StorageState: PayloadStorageStateUnknown,
			LoadState:    PayloadLoadStateUnknown,
		}
	}

	storageState := requestBodyStorageState(req)
	if loadState, ok := shortCircuitLoadState(storageState); ok {
		return PayloadLoadResult[objects.JSONRawMessage]{
			StorageState: storageState,
			LoadState:    loadState,
		}
	}

	meta := payloadLogMeta{
		payloadType:   "request_body",
		requestID:     req.ID,
		dataStorageID: req.DataStorageID,
	}

	switch storageState {
	case PayloadStorageStateDatabase:
		if req.RequestBodyChunked {
			data, err := LoadChunkedRequestBody(ctx, s.entFromContext(ctx), req.ProjectID, req.ID, 0, req.RequestBody)
			if err != nil {
				logPayloadStorageFailure(ctx, "Failed to load chunked request body", meta, err)

				return PayloadLoadResult[objects.JSONRawMessage]{
					StorageState: storageState,
					LoadState:    PayloadLoadStateReadFailed,
				}
			}

			return classifyJSONPayload(storageState, data, false)
		}

		return classifyJSONPayload(storageState, req.RequestBody, false)

	case PayloadStorageStateExternal:
		key := GenerateRequestBodyKey(req.ProjectID, req.ID)

		return s.loadExternalJSONPayload(ctx, storageState, req.DataStorageID, key, meta)

	default:
		// Historical NULL rows keep legacy resolution while surfacing external read errors.
		if req.RequestBodyChunked {
			data, err := LoadChunkedRequestBody(ctx, s.entFromContext(ctx), req.ProjectID, req.ID, 0, req.RequestBody)
			if err != nil {
				logPayloadStorageFailure(ctx, "Failed to load chunked request body", meta, err)

				return PayloadLoadResult[objects.JSONRawMessage]{
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateReadFailed,
				}
			}

			return classifyJSONPayload(PayloadStorageStateUnknown, data, true)
		}

		ds, err := s.getDataStorage(ctx, req.DataStorageID)
		if err != nil {
			if req.DataStorageID != 0 {
				logPayloadStorageFailure(ctx, "Failed to get data storage for legacy request body", meta, err)

				return PayloadLoadResult[objects.JSONRawMessage]{
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateStorageUnavailable,
				}
			}

			return classifyJSONPayload(PayloadStorageStateUnknown, req.RequestBody, true)
		}

		if s.shouldUseExternalStorage(ctx, ds) {
			if ds.Status != datastorage.StatusActive {
				return PayloadLoadResult[objects.JSONRawMessage]{
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateStorageUnavailable,
				}
			}

			key := GenerateRequestBodyKey(req.ProjectID, req.ID)

			return s.readExternalJSONPayload(ctx, PayloadStorageStateUnknown, ds, key, meta)
		}

		return classifyJSONPayload(PayloadStorageStateUnknown, req.RequestBody, true)
	}
}

// LoadResponseBodyResult returns the request response body together with explicit storage and load states.
func (s *RequestService) LoadResponseBodyResult(ctx context.Context, req *ent.Request) PayloadLoadResult[objects.JSONRawMessage] {
	if req == nil {
		return PayloadLoadResult[objects.JSONRawMessage]{
			StorageState: PayloadStorageStateUnknown,
			LoadState:    PayloadLoadStateUnknown,
		}
	}

	storageState := requestResponseBodyStorageState(req)
	if loadState, ok := shortCircuitLoadState(storageState); ok {
		return PayloadLoadResult[objects.JSONRawMessage]{
			StorageState: storageState,
			LoadState:    loadState,
		}
	}

	meta := payloadLogMeta{
		payloadType:   "response_body",
		requestID:     req.ID,
		dataStorageID: req.DataStorageID,
	}

	switch storageState {
	case PayloadStorageStateDatabase:
		if isExternalResponseBodyMarker(req.ResponseBody) {
			return PayloadLoadResult[objects.JSONRawMessage]{
				Data:         xjson.EmptyJSONRawMessage,
				StorageState: storageState,
				LoadState:    PayloadLoadStateEmpty,
			}
		}

		return classifyJSONPayload(storageState, req.ResponseBody, false)

	case PayloadStorageStateExternal:
		key := GenerateResponseBodyKey(req.ProjectID, req.ID)

		return s.loadExternalJSONPayload(ctx, storageState, req.DataStorageID, key, meta)

	default:
		// Realtime persists gateway audit metadata directly, including failed turns.
		if req.Format == llm.APIFormatOpenAIRealtime.String() {
			if isExternalResponseBodyMarker(req.ResponseBody) {
				return PayloadLoadResult[objects.JSONRawMessage]{
					Data:         xjson.EmptyJSONRawMessage,
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateUnknown,
				}
			}

			return classifyJSONPayload(PayloadStorageStateUnknown, req.ResponseBody, true)
		}

		if req.Status == request.StatusPending || req.Status == request.StatusProcessing {
			return PayloadLoadResult[objects.JSONRawMessage]{
				StorageState: PayloadStorageStateUnknown,
				LoadState:    PayloadLoadStatePending,
			}
		}

		if req.Status != request.StatusCompleted {
			return PayloadLoadResult[objects.JSONRawMessage]{
				StorageState: PayloadStorageStateUnknown,
				LoadState:    PayloadLoadStateUnknown,
			}
		}

		ds, err := s.getDataStorage(ctx, req.DataStorageID)
		if err != nil {
			if req.DataStorageID != 0 {
				logPayloadStorageFailure(ctx, "Failed to get data storage for legacy response body", meta, err)

				return PayloadLoadResult[objects.JSONRawMessage]{
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateStorageUnavailable,
				}
			}

			if isExternalResponseBodyMarker(req.ResponseBody) {
				return PayloadLoadResult[objects.JSONRawMessage]{
					Data:         xjson.EmptyJSONRawMessage,
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateUnknown,
				}
			}

			return classifyJSONPayload(PayloadStorageStateUnknown, req.ResponseBody, true)
		}

		if s.shouldUseExternalStorage(ctx, ds) {
			if ds.Status != datastorage.StatusActive {
				return PayloadLoadResult[objects.JSONRawMessage]{
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateStorageUnavailable,
				}
			}

			key := GenerateResponseBodyKey(req.ProjectID, req.ID)

			return s.readExternalJSONPayload(ctx, PayloadStorageStateUnknown, ds, key, meta)
		}

		if isExternalResponseBodyMarker(req.ResponseBody) {
			return PayloadLoadResult[objects.JSONRawMessage]{
				Data:         xjson.EmptyJSONRawMessage,
				StorageState: PayloadStorageStateUnknown,
				LoadState:    PayloadLoadStateUnknown,
			}
		}

		return classifyJSONPayload(PayloadStorageStateUnknown, req.ResponseBody, true)
	}
}

// LoadResponseChunksResult returns the request response chunks together with explicit storage and load states.
func (s *RequestService) LoadResponseChunksResult(ctx context.Context, req *ent.Request) PayloadLoadResult[[]objects.JSONRawMessage] {
	if req == nil {
		return PayloadLoadResult[[]objects.JSONRawMessage]{
			Data:         []objects.JSONRawMessage{},
			StorageState: PayloadStorageStateUnknown,
			LoadState:    PayloadLoadStateUnknown,
		}
	}

	// Live preview for active streaming requests.
	if req.Stream && req.Status == request.StatusProcessing {
		chunks := s.LiveStreamRegistry.GetRequestChunks(req.ID)
		if len(chunks) > 0 {
			return PayloadLoadResult[[]objects.JSONRawMessage]{
				Data:         chunks,
				StorageState: requestResponseChunksStorageState(req),
				LoadState:    PayloadLoadStateLoaded,
			}
		}

		return PayloadLoadResult[[]objects.JSONRawMessage]{
			Data:         []objects.JSONRawMessage{},
			StorageState: requestResponseChunksStorageState(req),
			LoadState:    PayloadLoadStatePending,
		}
	}

	storageState := requestResponseChunksStorageState(req)
	if loadState, ok := shortCircuitLoadState(storageState); ok {
		return PayloadLoadResult[[]objects.JSONRawMessage]{
			Data:         []objects.JSONRawMessage{},
			StorageState: storageState,
			LoadState:    loadState,
		}
	}

	meta := payloadLogMeta{
		payloadType:   "response_chunks",
		requestID:     req.ID,
		dataStorageID: req.DataStorageID,
	}

	switch storageState {
	case PayloadStorageStateDatabase:
		if isExternalResponseChunksMarker(req.ResponseChunks) {
			return PayloadLoadResult[[]objects.JSONRawMessage]{
				Data:         []objects.JSONRawMessage{},
				StorageState: storageState,
				LoadState:    PayloadLoadStateEmpty,
			}
		}

		return classifyChunksPayload(storageState, req.ResponseChunks, false)

	case PayloadStorageStateExternal:
		key := GenerateResponseChunksKey(req.ProjectID, req.ID)

		return s.loadExternalChunksPayload(ctx, storageState, req.DataStorageID, key, meta)

	default:
		if !req.Stream || !isFinishedStreamStatus(req.Status) {
			if req.Stream && (req.Status == request.StatusPending || req.Status == request.StatusProcessing) {
				return PayloadLoadResult[[]objects.JSONRawMessage]{
					Data:         []objects.JSONRawMessage{},
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStatePending,
				}
			}

			return PayloadLoadResult[[]objects.JSONRawMessage]{
				Data:         []objects.JSONRawMessage{},
				StorageState: PayloadStorageStateUnknown,
				LoadState:    PayloadLoadStateUnknown,
			}
		}

		ds, err := s.getDataStorage(ctx, req.DataStorageID)
		if err != nil {
			if chunks := sanitizeLoadedResponseChunks(req.ResponseChunks); len(chunks) > 0 {
				return classifyChunksPayload(PayloadStorageStateUnknown, chunks, true)
			}

			if req.DataStorageID != 0 {
				logPayloadStorageFailure(ctx, "Failed to get data storage for legacy response chunks", meta, err)

				return PayloadLoadResult[[]objects.JSONRawMessage]{
					Data:         []objects.JSONRawMessage{},
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateStorageUnavailable,
				}
			}

			return PayloadLoadResult[[]objects.JSONRawMessage]{
				Data:         []objects.JSONRawMessage{},
				StorageState: PayloadStorageStateUnknown,
				LoadState:    PayloadLoadStateUnknown,
			}
		}

		if s.shouldUseExternalStorage(ctx, ds) {
			if ds.Status != datastorage.StatusActive {
				return PayloadLoadResult[[]objects.JSONRawMessage]{
					Data:         []objects.JSONRawMessage{},
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateStorageUnavailable,
				}
			}

			key := GenerateResponseChunksKey(req.ProjectID, req.ID)

			return s.readExternalChunksPayload(ctx, PayloadStorageStateUnknown, ds, key, meta)
		}

		return classifyChunksPayload(PayloadStorageStateUnknown, sanitizeLoadedResponseChunks(req.ResponseChunks), true)
	}
}

// LoadRequestExecutionRequestBodyResult returns the execution request body with explicit storage and load states.
func (s *RequestService) LoadRequestExecutionRequestBodyResult(ctx context.Context, exec *ent.RequestExecution) PayloadLoadResult[objects.JSONRawMessage] {
	if exec == nil {
		return PayloadLoadResult[objects.JSONRawMessage]{
			StorageState: PayloadStorageStateUnknown,
			LoadState:    PayloadLoadStateUnknown,
		}
	}

	storageState := executionRequestBodyStorageState(exec)
	if loadState, ok := shortCircuitLoadState(storageState); ok {
		return PayloadLoadResult[objects.JSONRawMessage]{
			StorageState: storageState,
			LoadState:    loadState,
		}
	}

	meta := payloadLogMeta{
		payloadType:   "execution_request_body",
		requestID:     exec.RequestID,
		executionID:   exec.ID,
		dataStorageID: exec.DataStorageID,
	}

	switch storageState {
	case PayloadStorageStateDatabase:
		if exec.RequestBodyChunked {
			data, err := LoadChunkedRequestBody(ctx, s.entFromContext(ctx), exec.ProjectID, 0, exec.ID, exec.RequestBody)
			if err != nil {
				logPayloadStorageFailure(ctx, "Failed to load chunked execution request body", meta, err)

				return PayloadLoadResult[objects.JSONRawMessage]{
					StorageState: storageState,
					LoadState:    PayloadLoadStateReadFailed,
				}
			}

			return classifyJSONPayload(storageState, data, false)
		}

		return classifyJSONPayload(storageState, exec.RequestBody, false)

	case PayloadStorageStateExternal:
		key := GenerateExecutionRequestBodyKey(exec.ProjectID, exec.RequestID, exec.ID)

		return s.loadExternalJSONPayload(ctx, storageState, exec.DataStorageID, key, meta)

	default:
		if exec.RequestBodyChunked {
			data, err := LoadChunkedRequestBody(ctx, s.entFromContext(ctx), exec.ProjectID, 0, exec.ID, exec.RequestBody)
			if err != nil {
				logPayloadStorageFailure(ctx, "Failed to load chunked execution request body", meta, err)

				return PayloadLoadResult[objects.JSONRawMessage]{
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateReadFailed,
				}
			}

			return classifyJSONPayload(PayloadStorageStateUnknown, data, true)
		}

		ds, err := s.getDataStorage(ctx, exec.DataStorageID)
		if err != nil {
			if exec.DataStorageID != 0 {
				logPayloadStorageFailure(ctx, "Failed to get data storage for legacy execution request body", meta, err)

				return PayloadLoadResult[objects.JSONRawMessage]{
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateStorageUnavailable,
				}
			}

			return classifyJSONPayload(PayloadStorageStateUnknown, exec.RequestBody, true)
		}

		if s.shouldUseExternalStorage(ctx, ds) {
			if ds.Status != datastorage.StatusActive {
				return PayloadLoadResult[objects.JSONRawMessage]{
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateStorageUnavailable,
				}
			}

			key := GenerateExecutionRequestBodyKey(exec.ProjectID, exec.RequestID, exec.ID)

			return s.readExternalJSONPayload(ctx, PayloadStorageStateUnknown, ds, key, meta)
		}

		return classifyJSONPayload(PayloadStorageStateUnknown, exec.RequestBody, true)
	}
}

// LoadRequestExecutionResponseBodyResult returns the execution response body with explicit storage and load states.
func (s *RequestService) LoadRequestExecutionResponseBodyResult(ctx context.Context, exec *ent.RequestExecution) PayloadLoadResult[objects.JSONRawMessage] {
	if exec == nil {
		return PayloadLoadResult[objects.JSONRawMessage]{
			StorageState: PayloadStorageStateUnknown,
			LoadState:    PayloadLoadStateUnknown,
		}
	}

	storageState := executionResponseBodyStorageState(exec)
	if loadState, ok := shortCircuitLoadState(storageState); ok {
		return PayloadLoadResult[objects.JSONRawMessage]{
			StorageState: storageState,
			LoadState:    loadState,
		}
	}

	meta := payloadLogMeta{
		payloadType:   "execution_response_body",
		requestID:     exec.RequestID,
		executionID:   exec.ID,
		dataStorageID: exec.DataStorageID,
	}

	switch storageState {
	case PayloadStorageStateDatabase:
		if isExternalResponseBodyMarker(exec.ResponseBody) {
			return PayloadLoadResult[objects.JSONRawMessage]{
				Data:         xjson.EmptyJSONRawMessage,
				StorageState: storageState,
				LoadState:    PayloadLoadStateEmpty,
			}
		}

		return classifyJSONPayload(storageState, exec.ResponseBody, false)

	case PayloadStorageStateExternal:
		key := GenerateExecutionResponseBodyKey(exec.ProjectID, exec.RequestID, exec.ID)

		return s.loadExternalJSONPayload(ctx, storageState, exec.DataStorageID, key, meta)

	default:
		if exec.Status == requestexecution.StatusPending || exec.Status == requestexecution.StatusProcessing {
			return PayloadLoadResult[objects.JSONRawMessage]{
				StorageState: PayloadStorageStateUnknown,
				LoadState:    PayloadLoadStatePending,
			}
		}

		if exec.Status != requestexecution.StatusCompleted {
			return PayloadLoadResult[objects.JSONRawMessage]{
				StorageState: PayloadStorageStateUnknown,
				LoadState:    PayloadLoadStateUnknown,
			}
		}

		ds, err := s.getDataStorage(ctx, exec.DataStorageID)
		if err != nil {
			if exec.DataStorageID != 0 {
				logPayloadStorageFailure(ctx, "Failed to get data storage for legacy execution response body", meta, err)

				return PayloadLoadResult[objects.JSONRawMessage]{
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateStorageUnavailable,
				}
			}

			if isExternalResponseBodyMarker(exec.ResponseBody) {
				return PayloadLoadResult[objects.JSONRawMessage]{
					Data:         xjson.EmptyJSONRawMessage,
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateUnknown,
				}
			}

			return classifyJSONPayload(PayloadStorageStateUnknown, exec.ResponseBody, true)
		}

		if s.shouldUseExternalStorage(ctx, ds) {
			if ds.Status != datastorage.StatusActive {
				return PayloadLoadResult[objects.JSONRawMessage]{
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateStorageUnavailable,
				}
			}

			key := GenerateExecutionResponseBodyKey(exec.ProjectID, exec.RequestID, exec.ID)

			return s.readExternalJSONPayload(ctx, PayloadStorageStateUnknown, ds, key, meta)
		}

		if isExternalResponseBodyMarker(exec.ResponseBody) {
			return PayloadLoadResult[objects.JSONRawMessage]{
				Data:         xjson.EmptyJSONRawMessage,
				StorageState: PayloadStorageStateUnknown,
				LoadState:    PayloadLoadStateUnknown,
			}
		}

		return classifyJSONPayload(PayloadStorageStateUnknown, exec.ResponseBody, true)
	}
}

// LoadRequestExecutionResponseChunksResult returns the execution response chunks with explicit storage and load states.
func (s *RequestService) LoadRequestExecutionResponseChunksResult(ctx context.Context, exec *ent.RequestExecution) PayloadLoadResult[[]objects.JSONRawMessage] {
	if exec == nil {
		return PayloadLoadResult[[]objects.JSONRawMessage]{
			Data:         []objects.JSONRawMessage{},
			StorageState: PayloadStorageStateUnknown,
			LoadState:    PayloadLoadStateUnknown,
		}
	}

	if exec.Stream && exec.Status == requestexecution.StatusProcessing {
		chunks := s.LiveStreamRegistry.GetExecutionChunks(exec.ID)
		if len(chunks) > 0 {
			return PayloadLoadResult[[]objects.JSONRawMessage]{
				Data:         chunks,
				StorageState: executionResponseChunksStorageState(exec),
				LoadState:    PayloadLoadStateLoaded,
			}
		}

		return PayloadLoadResult[[]objects.JSONRawMessage]{
			Data:         []objects.JSONRawMessage{},
			StorageState: executionResponseChunksStorageState(exec),
			LoadState:    PayloadLoadStatePending,
		}
	}

	storageState := executionResponseChunksStorageState(exec)
	if loadState, ok := shortCircuitLoadState(storageState); ok {
		return PayloadLoadResult[[]objects.JSONRawMessage]{
			Data:         []objects.JSONRawMessage{},
			StorageState: storageState,
			LoadState:    loadState,
		}
	}

	meta := payloadLogMeta{
		payloadType:   "execution_response_chunks",
		requestID:     exec.RequestID,
		executionID:   exec.ID,
		dataStorageID: exec.DataStorageID,
	}

	switch storageState {
	case PayloadStorageStateDatabase:
		if isExternalResponseChunksMarker(exec.ResponseChunks) {
			return PayloadLoadResult[[]objects.JSONRawMessage]{
				Data:         []objects.JSONRawMessage{},
				StorageState: storageState,
				LoadState:    PayloadLoadStateEmpty,
			}
		}

		return classifyChunksPayload(storageState, exec.ResponseChunks, false)

	case PayloadStorageStateExternal:
		key := GenerateExecutionResponseChunksKey(exec.ProjectID, exec.RequestID, exec.ID)

		return s.loadExternalChunksPayload(ctx, storageState, exec.DataStorageID, key, meta)

	default:
		if !exec.Stream || !isFinishedExecutionStatus(exec.Status) {
			if exec.Stream && (exec.Status == requestexecution.StatusPending || exec.Status == requestexecution.StatusProcessing) {
				return PayloadLoadResult[[]objects.JSONRawMessage]{
					Data:         []objects.JSONRawMessage{},
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStatePending,
				}
			}

			return PayloadLoadResult[[]objects.JSONRawMessage]{
				Data:         []objects.JSONRawMessage{},
				StorageState: PayloadStorageStateUnknown,
				LoadState:    PayloadLoadStateUnknown,
			}
		}

		ds, err := s.getDataStorage(ctx, exec.DataStorageID)
		if err != nil {
			if chunks := sanitizeLoadedResponseChunks(exec.ResponseChunks); len(chunks) > 0 {
				return classifyChunksPayload(PayloadStorageStateUnknown, chunks, true)
			}

			if exec.DataStorageID != 0 {
				logPayloadStorageFailure(ctx, "Failed to get data storage for legacy execution response chunks", meta, err)

				return PayloadLoadResult[[]objects.JSONRawMessage]{
					Data:         []objects.JSONRawMessage{},
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateStorageUnavailable,
				}
			}

			return PayloadLoadResult[[]objects.JSONRawMessage]{
				Data:         []objects.JSONRawMessage{},
				StorageState: PayloadStorageStateUnknown,
				LoadState:    PayloadLoadStateUnknown,
			}
		}

		if s.shouldUseExternalStorage(ctx, ds) {
			if ds.Status != datastorage.StatusActive {
				return PayloadLoadResult[[]objects.JSONRawMessage]{
					Data:         []objects.JSONRawMessage{},
					StorageState: PayloadStorageStateUnknown,
					LoadState:    PayloadLoadStateStorageUnavailable,
				}
			}

			key := GenerateExecutionResponseChunksKey(exec.ProjectID, exec.RequestID, exec.ID)

			return s.readExternalChunksPayload(ctx, PayloadStorageStateUnknown, ds, key, meta)
		}

		return classifyChunksPayload(PayloadStorageStateUnknown, sanitizeLoadedResponseChunks(exec.ResponseChunks), true)
	}
}

func toJSONPayload(res PayloadLoadResult[objects.JSONRawMessage]) *JSONPayload {
	return &JSONPayload{
		StorageState: res.StorageState,
		LoadState:    res.LoadState,
		Data:         res.Data,
	}
}

func toJSONChunksPayload(res PayloadLoadResult[[]objects.JSONRawMessage]) *JSONChunksPayload {
	data := res.Data
	if data == nil {
		data = []objects.JSONRawMessage{}
	}

	return &JSONChunksPayload{
		StorageState: res.StorageState,
		LoadState:    res.LoadState,
		Data:         data,
	}
}

// LoadRequestPayloads loads all three payloads for a Request with explicit states.
func (s *RequestService) LoadRequestPayloads(ctx context.Context, req *ent.Request) *RequestPayloads {
	return &RequestPayloads{
		RequestBody:    toJSONPayload(s.LoadRequestBodyResult(ctx, req)),
		ResponseBody:   toJSONPayload(s.LoadResponseBodyResult(ctx, req)),
		ResponseChunks: toJSONChunksPayload(s.LoadResponseChunksResult(ctx, req)),
	}
}

// LoadRequestExecutionPayloads loads all three payloads for a RequestExecution with explicit states.
func (s *RequestService) LoadRequestExecutionPayloads(ctx context.Context, exec *ent.RequestExecution) *RequestPayloads {
	return &RequestPayloads{
		RequestBody:    toJSONPayload(s.LoadRequestExecutionRequestBodyResult(ctx, exec)),
		ResponseBody:   toJSONPayload(s.LoadRequestExecutionResponseBodyResult(ctx, exec)),
		ResponseChunks: toJSONChunksPayload(s.LoadRequestExecutionResponseChunksResult(ctx, exec)),
	}
}
