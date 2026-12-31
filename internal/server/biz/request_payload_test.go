// 职责: 验证请求与执行载荷的显式持久化状态迁移、读取分类、历史行兼容与 Responses 会话故障语义。
// 关联文件:
//
//	internal/server/biz/request_payload.go
//	internal/server/biz/request.go
//
// 遵循的 Rules:
//
//	.agents/rules/go-general.md
//
// 注意事项:
//
//	只使用 SQLite 内存库与注入的 ObjectStore，不依赖外部对象存储服务。

package biz

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/contexts"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/ent/datastorage"
	"github.com/looplj/axonhub/internal/ent/request"
	"github.com/looplj/axonhub/internal/ent/requestexecution"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
)

type stubPayloadObjectStore struct {
	data    map[string][]byte
	putErr  error
	getErr  error
	getHits int
}

func (s *stubPayloadObjectStore) PutObject(_ context.Context, key string, data []byte) error {
	if s.putErr != nil {
		return s.putErr
	}
	if s.data == nil {
		s.data = make(map[string][]byte)
	}
	s.data[key] = append([]byte(nil), data...)
	return nil
}

func (s *stubPayloadObjectStore) GetObject(_ context.Context, key string) ([]byte, error) {
	s.getHits++
	if s.getErr != nil {
		return nil, s.getErr
	}
	v, ok := s.data[key]
	if !ok {
		return nil, os.ErrNotExist
	}
	return append([]byte(nil), v...), nil
}

func (s *stubPayloadObjectStore) PutObjectStream(ctx context.Context, key string, r io.Reader, _ int64) (int64, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return 0, err
	}
	if err := s.PutObject(ctx, key, data); err != nil {
		return 0, err
	}
	return int64(len(data)), nil
}

func (s *stubPayloadObjectStore) OpenObject(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	data, err := s.GetObject(ctx, key)
	if err != nil {
		return nil, 0, err
	}
	return io.NopCloser(bytes.NewReader(data)), int64(len(data)), nil
}

func (s *stubPayloadObjectStore) DeleteObject(_ context.Context, key string) error {
	delete(s.data, key)
	return nil
}

func (s *stubPayloadObjectStore) StatObject(_ context.Context, key string) (int64, error) {
	v, ok := s.data[key]
	if !ok {
		return 0, os.ErrNotExist
	}
	return int64(len(v)), nil
}

func createExternalTestStorage(t *testing.T, svc *RequestService, client *ent.Client, ctx context.Context, name string, store *stubPayloadObjectStore) *ent.DataStorage {
	t.Helper()
	ds := client.DataStorage.Create().
		SetName(name).
		SetDescription("test external storage").
		SetPrimary(false).
		SetType(datastorage.TypeS3).
		SetSettings(&objects.DataStorageSettings{S3: &objects.S3{BucketName: "test"}}).
		SetStatus(datastorage.StatusActive).
		SaveX(ctx)
	svc.DataStorageService.fsCacheMu.Lock()
	svc.DataStorageService.objectStoreCache[ds.ID] = store
	svc.DataStorageService.fsCacheMu.Unlock()
	return ds
}

func TestRequestPayloadStates_WriteFailureAndReadClassification(t *testing.T) {
	svc, client, ctx := setupTestRequestService(t)
	defer client.Close()

	project := client.Project.Create().SetName("payload-state-test").SaveX(ctx)
	ctx = contexts.WithProjectID(ctx, project.ID)

	chRow := client.Channel.Create().
		SetName("payload-channel").
		SetType(channel.TypeOpenai).
		SetBaseURL("https://example.test").
		SetCredentials(objects.ChannelCredentials{APIKey: "synthetic"}).
		SetSupportedModels([]string{"gpt-test"}).
		SetDefaultTestModel("gpt-test").
		SaveX(ctx)
	ch := &Channel{Channel: chRow}

	store := &stubPayloadObjectStore{putErr: errors.New("s3 write failed")}
	ds := createExternalTestStorage(t, svc, client, ctx, "ext-fail", store)
	require.NoError(t, svc.SystemService.SetDefaultDataStorageID(ctx, ds.ID))

	policy := defaultStoragePolicy
	policy.StoreRequestBody = true
	policy.StoreResponseBody = true
	policy.StoreChunks = true
	require.NoError(t, svc.SystemService.SetStoragePolicy(ctx, &policy))

	// 1. External write failure must not fail CreateRequest or CreateRequestExecution.
	req, err := svc.CreateRequest(ctx, &llm.Request{Model: "gpt-test", Stream: new(true)}, &httpclient.Request{
		JSONBody: []byte(`{"model":"gpt-test","messages":[{"role":"user","content":"hi"}]}`),
	}, llm.APIFormatOpenAIChatCompletion)
	require.NoError(t, err)
	require.NotNil(t, req.RequestBodyStorageState)
	require.Equal(t, request.RequestBodyStorageStateWriteFailed, *req.RequestBodyStorageState)

	exec, err := svc.CreateRequestExecution(ctx, ch, "gpt-test", req, httpclient.Request{
		JSONBody: []byte(`{"model":"gpt-test"}`),
	}, llm.APIFormatOpenAIChatCompletion, false)
	require.NoError(t, err)
	require.NotNil(t, exec.RequestBodyStorageState)
	require.Equal(t, requestexecution.RequestBodyStorageStateWriteFailed, *exec.RequestBodyStorageState)

	// 2. External write failure on finalization must not fail request/execution completion.
	chunks := []*httpclient.StreamEvent{{Type: "message", Data: []byte(`{"delta":"ok"}`)}}
	require.NoError(t, svc.UpdateRequestFinalized(ctx, req, request.StatusCompleted, "ext-1", map[string]any{"id": "resp-1"}, nil, nil, chunks...))
	require.NoError(t, svc.UpdateRequestExecutionFinalized(ctx, exec, requestexecution.StatusCompleted, "", "ext-1", map[string]any{"id": "resp-1"}, nil, "", nil, chunks...))

	reqRow := client.Request.GetX(ctx, req.ID)
	execRow := client.RequestExecution.GetX(ctx, exec.ID)

	// WRITE_FAILED must short-circuit without touching external storage.
	store.getHits = 0
	reqPayloads := svc.LoadRequestPayloads(ctx, reqRow)
	require.Equal(t, PayloadStorageStateWriteFailed, reqPayloads.RequestBody.StorageState)
	require.Equal(t, PayloadLoadStateWriteFailed, reqPayloads.RequestBody.LoadState)
	require.Equal(t, PayloadStorageStateWriteFailed, reqPayloads.ResponseBody.StorageState)
	require.Equal(t, PayloadLoadStateWriteFailed, reqPayloads.ResponseBody.LoadState)
	require.Equal(t, PayloadStorageStateWriteFailed, reqPayloads.ResponseChunks.StorageState)
	require.Equal(t, PayloadLoadStateWriteFailed, reqPayloads.ResponseChunks.LoadState)
	require.Equal(t, 0, store.getHits, "write_failed payloads must not attempt object storage reads")

	execPayloads := svc.LoadRequestExecutionPayloads(ctx, execRow)
	require.Equal(t, PayloadLoadStateWriteFailed, execPayloads.RequestBody.LoadState)
	require.Equal(t, PayloadLoadStateWriteFailed, execPayloads.ResponseBody.LoadState)
	require.Equal(t, PayloadLoadStateWriteFailed, execPayloads.ResponseChunks.LoadState)

	// Legacy scalar loaders remain backward-compatible.
	legacyReqBody, err := svc.LoadRequestBody(ctx, reqRow)
	require.NoError(t, err)
	require.Equal(t, `{}`, string(legacyReqBody))
	legacyRespBody, err := svc.LoadResponseBody(ctx, reqRow)
	require.NoError(t, err)
	require.Equal(t, `{}`, string(legacyRespBody))
	legacyChunks, err := svc.LoadResponseChunks(ctx, reqRow)
	require.NoError(t, err)
	require.Empty(t, legacyChunks)

	// 3. Successful external writes -> test NOT_FOUND, READ_FAILED, INVALID_DATA, STORAGE_UNAVAILABLE.
	store.putErr = nil
	req2, err := svc.CreateRequest(ctx, &llm.Request{Model: "gpt-test", Stream: new(true)}, &httpclient.Request{
		JSONBody: []byte(`{"model":"gpt-test","input":"hello"}`),
	}, llm.APIFormatOpenAIChatCompletion)
	require.NoError(t, err)
	require.NoError(t, svc.UpdateRequestFinalized(ctx, req2, request.StatusCompleted, "ext-2", map[string]any{"ok": true}, nil, nil, chunks...))
	req2Row := client.Request.GetX(ctx, req2.ID)

	loaded := svc.LoadRequestPayloads(ctx, req2Row)
	require.Equal(t, PayloadStorageStateExternal, loaded.RequestBody.StorageState)
	require.Equal(t, PayloadLoadStateLoaded, loaded.RequestBody.LoadState)
	require.JSONEq(t, `{"model":"gpt-test","input":"hello"}`, string(loaded.RequestBody.Data))
	require.Equal(t, PayloadLoadStateLoaded, loaded.ResponseBody.LoadState)
	require.Equal(t, PayloadLoadStateLoaded, loaded.ResponseChunks.LoadState)
	require.Len(t, loaded.ResponseChunks.Data, 1)

	// Missing object -> NOT_FOUND.
	delete(store.data, normalizeObjectKey(GenerateRequestBodyKey(req2Row.ProjectID, req2Row.ID)))
	require.Equal(t, PayloadLoadStateNotFound, svc.LoadRequestBodyResult(ctx, req2Row).LoadState)

	// Invalid JSON -> INVALID_DATA.
	store.data[normalizeObjectKey(GenerateResponseBodyKey(req2Row.ProjectID, req2Row.ID))] = []byte(`{not-json`)
	require.Equal(t, PayloadLoadStateInvalidData, svc.LoadResponseBodyResult(ctx, req2Row).LoadState)

	// Read error -> READ_FAILED.
	store.getErr = errors.New("network timeout")
	require.Equal(t, PayloadLoadStateReadFailed, svc.LoadResponseChunksResult(ctx, req2Row).LoadState)
	store.getErr = nil

	// Archived storage -> STORAGE_UNAVAILABLE.
	client.DataStorage.UpdateOneID(ds.ID).SetStatus(datastorage.StatusArchived).ExecX(ctx)
	_ = svc.DataStorageService.Cache.Delete(ctx, fmt.Sprintf("datastorage:%d", ds.ID))
	require.Equal(t, PayloadLoadStateStorageUnavailable, svc.LoadResponseBodyResult(ctx, req2Row).LoadState)
}

func TestRequestPayloadStates_NotStoredVsEmptyAndLegacyNull(t *testing.T) {
	svc, client, ctx := setupTestRequestService(t)
	defer client.Close()

	project := client.Project.Create().SetName("policy-vs-empty").SaveX(ctx)
	ctx = contexts.WithProjectID(ctx, project.ID)

	primary := client.DataStorage.Create().
		SetName("primary").
		SetDescription("primary db").
		SetPrimary(true).
		SetType(datastorage.TypeDatabase).
		SetSettings(&objects.DataStorageSettings{}).
		SetStatus(datastorage.StatusActive).
		SaveX(ctx)
	require.NoError(t, svc.SystemService.SetDefaultDataStorageID(ctx, primary.ID))

	// 1. Policy disabled -> NOT_STORED.
	disabledPolicy := defaultStoragePolicy
	disabledPolicy.StoreRequestBody = false
	disabledPolicy.StoreResponseBody = false
	disabledPolicy.StoreChunks = false
	require.NoError(t, svc.SystemService.SetStoragePolicy(ctx, &disabledPolicy))

	reqDisabled, err := svc.CreateRequest(ctx, &llm.Request{Model: "gpt-test", Stream: new(true)}, &httpclient.Request{
		JSONBody: []byte(`{"model":"gpt-test"}`),
	}, llm.APIFormatOpenAIChatCompletion)
	require.NoError(t, err)
	require.NoError(t, svc.UpdateRequestFinalized(ctx, reqDisabled, request.StatusCompleted, "ext-disabled", map[string]any{"ok": true}, nil, nil,
		&httpclient.StreamEvent{Type: "message", Data: []byte(`{"delta":"hi"}`)}))

	disabledRow := client.Request.GetX(ctx, reqDisabled.ID)
	disabledPayloads := svc.LoadRequestPayloads(ctx, disabledRow)
	require.Equal(t, PayloadStorageStateNotStored, disabledPayloads.RequestBody.StorageState)
	require.Equal(t, PayloadLoadStateNotStored, disabledPayloads.RequestBody.LoadState)
	require.Equal(t, PayloadStorageStateNotStored, disabledPayloads.ResponseBody.StorageState)
	require.Equal(t, PayloadLoadStateNotStored, disabledPayloads.ResponseBody.LoadState)
	require.Equal(t, PayloadStorageStateNotStored, disabledPayloads.ResponseChunks.StorageState)
	require.Equal(t, PayloadLoadStateNotStored, disabledPayloads.ResponseChunks.LoadState)

	// Status-only follow-up update without chunks must NOT overwrite response_chunks_storage_state.
	require.NoError(t, svc.UpdateRequestStatusFromError(ctx, disabledRow, errors.New("late error"), nil))
	disabledRowAfter := client.Request.GetX(ctx, reqDisabled.ID)
	require.NotNil(t, disabledRowAfter.ResponseChunksStorageState)
	require.Equal(t, request.ResponseChunksStorageStateNotStored, *disabledRowAfter.ResponseChunksStorageState)

	// 2. Policy enabled with genuinely empty response {} -> DATABASE + EMPTY with raw {}.
	enabledPolicy := defaultStoragePolicy
	enabledPolicy.StoreRequestBody = true
	enabledPolicy.StoreResponseBody = true
	enabledPolicy.StoreChunks = true
	require.NoError(t, svc.SystemService.SetStoragePolicy(ctx, &enabledPolicy))

	reqEmpty, err := svc.CreateRequest(ctx, &llm.Request{Model: "gpt-test", Stream: new(true)}, &httpclient.Request{
		JSONBody: []byte(`{}`),
	}, llm.APIFormatOpenAIChatCompletion)
	require.NoError(t, err)
	require.NoError(t, svc.UpdateRequestFinalized(ctx, reqEmpty, request.StatusCompleted, "ext-empty", map[string]any{}, nil, nil,
		&httpclient.StreamEvent{Type: "message", Data: llm.DoneStreamEvent.Data}))

	emptyRow := client.Request.GetX(ctx, reqEmpty.ID)
	emptyPayloads := svc.LoadRequestPayloads(ctx, emptyRow)
	require.Equal(t, PayloadStorageStateDatabase, emptyPayloads.RequestBody.StorageState)
	require.Equal(t, PayloadLoadStateEmpty, emptyPayloads.RequestBody.LoadState)
	require.JSONEq(t, `{}`, string(emptyPayloads.RequestBody.Data))
	require.Equal(t, PayloadStorageStateDatabase, emptyPayloads.ResponseBody.StorageState)
	require.Equal(t, PayloadLoadStateEmpty, emptyPayloads.ResponseBody.LoadState)
	require.JSONEq(t, `{}`, string(emptyPayloads.ResponseBody.Data))
	require.Equal(t, PayloadStorageStateDatabase, emptyPayloads.ResponseChunks.StorageState)
	require.Equal(t, PayloadLoadStateEmpty, emptyPayloads.ResponseChunks.LoadState)
	require.Empty(t, emptyPayloads.ResponseChunks.Data)

	// 3. Historical NULL row with external read failure must report READ_FAILED, not empty.
	extStore := &stubPayloadObjectStore{getErr: errors.New("s3 down")}
	extDS := createExternalTestStorage(t, svc, client, ctx, "legacy-ext", extStore)
	legacyReq := client.Request.Create().
		SetProjectID(project.ID).
		SetModelID("gpt-test").
		SetDataStorageID(extDS.ID).
		SetRequestBody([]byte(`{}`)).
		SetResponseBody(ExternalResponseBodyMarker).
		SetStatus(request.StatusCompleted).
		SaveX(ctx)
	require.Nil(t, legacyReq.RequestBodyStorageState)
	require.Nil(t, legacyReq.ResponseBodyStorageState)

	legacyReqRes := svc.LoadRequestBodyResult(ctx, legacyReq)
	require.Equal(t, PayloadStorageStateUnknown, legacyReqRes.StorageState)
	require.Equal(t, PayloadLoadStateReadFailed, legacyReqRes.LoadState)

	legacyRespRes := svc.LoadResponseBodyResult(ctx, legacyReq)
	require.Equal(t, PayloadStorageStateUnknown, legacyRespRes.StorageState)
	require.Equal(t, PayloadLoadStateReadFailed, legacyRespRes.LoadState)
}

func TestLoadCompletedResponsesSession_SurfacesStorageErrors(t *testing.T) {
	svc, client, ctx := setupTestRequestService(t)
	defer client.Close()

	project := client.Project.Create().SetName("responses-err").SaveX(ctx)
	apiKey := client.APIKey.Create().SetKey("sk-test-err").SetName("k1").SetProject(project).SaveX(ctx)

	extStore := &stubPayloadObjectStore{getErr: errors.New("storage timeout")}
	extDS := createExternalTestStorage(t, svc, client, ctx, "resp-ext", extStore)

	req := client.Request.Create().
		SetAPIKeyID(apiKey.ID).
		SetProjectID(project.ID).
		SetModelID("gpt-5").
		SetFormat(string(llm.APIFormatOpenAIResponse)).
		SetExternalID("resp_storage_err").
		SetStatus(request.StatusCompleted).
		SetDataStorageID(extDS.ID).
		SetRequestBody([]byte(`{}`)).
		SetRequestBodyStorageState(request.RequestBodyStorageStateExternal).
		SetResponseBody(ExternalResponseBodyMarker).
		SetResponseBodyStorageState(request.ResponseBodyStorageStateExternal).
		SaveX(ctx)
	require.NotNil(t, req)

	lookupCtx := contexts.WithProjectID(contexts.WithAPIKey(ctx, apiKey), project.ID)
	_, _, found, err := svc.LoadCompletedResponsesSession(lookupCtx, "resp_storage_err")
	require.Error(t, err, "external storage failure must not be mistaken for session not found")
	require.False(t, found)

	// NOT_STORED should return found=false without error.
	client.Request.UpdateOneID(req.ID).
		SetRequestBodyStorageState(request.RequestBodyStorageStateNotStored).
		SetResponseBodyStorageState(request.ResponseBodyStorageStateNotStored).
		ExecX(ctx)
	_, _, found, err = svc.LoadCompletedResponsesSession(lookupCtx, "resp_storage_err")
	require.NoError(t, err)
	require.False(t, found)
}
