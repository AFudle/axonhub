// 职责: 验证 Request.payloads 与 RequestExecution.payloads GraphQL 解析器返回显式载荷状态且不因读取失败中断详情查询。
// 关联文件:
//
//	internal/server/gql/request_payload.resolvers.go
//	internal/server/biz/request_payload.go
//
// 遵循的 Rules:
//
//	.agents/rules/ent-graphql.md
//
// 注意事项:
//
//	验证对象存储缺失与写入失败时，payloads 返回明确状态对象而不返回 GraphQL 顶层错误。

package gql

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/authz"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/datastorage"
	"github.com/looplj/axonhub/internal/ent/enttest"
	"github.com/looplj/axonhub/internal/ent/request"
	"github.com/looplj/axonhub/internal/ent/requestexecution"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/pkg/xcache"
	"github.com/looplj/axonhub/internal/server/biz"
)

func TestRequestPayloadsResolver_ExplicitStatesWithoutQueryError(t *testing.T) {
	client := enttest.NewEntClient(t, "sqlite3", "file:request_payloads_gql?mode=memory&_fk=0")
	defer client.Close()

	ctx := authz.WithTestBypass(ent.NewContext(context.Background(), client))

	systemService := biz.NewSystemService(biz.SystemServiceParams{
		Ent:         client,
		CacheConfig: xcache.Config{Mode: xcache.ModeMemory},
	})
	dataStorageService := biz.NewDataStorageService(biz.DataStorageServiceParams{
		Client:        client,
		SystemService: systemService,
		CacheConfig:   systemService.CacheConfig,
	})
	requestService := biz.NewRequestService(client, systemService.CacheConfig, systemService, nil, dataStorageService, biz.NewLiveStreamRegistry())

	project := client.Project.Create().SetName("gql-payload-test").SaveX(ctx)
	dir := t.TempDir()
	extDS := client.DataStorage.Create().
		SetName("fs-ext").
		SetDescription("fs external").
		SetPrimary(false).
		SetType(datastorage.TypeFs).
		SetSettings(&objects.DataStorageSettings{Directory: &dir}).
		SetStatus(datastorage.StatusActive).
		SaveX(ctx)

	req := client.Request.Create().
		SetProjectID(project.ID).
		SetModelID("gpt-test").
		SetDataStorageID(extDS.ID).
		SetRequestBody([]byte(`{}`)).
		SetRequestBodyStorageState(request.RequestBodyStorageStateWriteFailed).
		SetResponseBody(biz.ExternalResponseBodyMarker).
		SetResponseBodyStorageState(request.ResponseBodyStorageStateExternal).
		SetResponseChunks([]objects.JSONRawMessage{}).
		SetResponseChunksStorageState(request.ResponseChunksStorageStateCleared).
		SetStatus(request.StatusCompleted).
		SetStream(true).
		SaveX(ctx)

	exec := client.RequestExecution.Create().
		SetProjectID(project.ID).
		SetRequestID(req.ID).
		SetModelID("gpt-test").
		SetDataStorageID(extDS.ID).
		SetRequestBody([]byte(`{"hello":"world"}`)).
		SetRequestBodyStorageState(requestexecution.RequestBodyStorageStateDatabase).
		SetResponseBody([]byte(`{}`)).
		SetResponseBodyStorageState(requestexecution.ResponseBodyStorageStateNotStored).
		SetResponseChunks([]objects.JSONRawMessage{}).
		SetResponseChunksStorageState(requestexecution.ResponseChunksStorageStateExternalPending).
		SetStatus(requestexecution.StatusCompleted).
		SetStream(true).
		SaveX(ctx)

	resolver := &Resolver{
		client:         client,
		requestService: requestService,
	}

	// Pass sparse structs (as field collection does) to verify hidden columns are re-selected.
	reqPayloads, err := resolver.Request().Payloads(ctx, &ent.Request{ID: req.ID})
	require.NoError(t, err)
	require.Equal(t, biz.PayloadStorageStateWriteFailed, reqPayloads.RequestBody.StorageState)
	require.Equal(t, biz.PayloadLoadStateWriteFailed, reqPayloads.RequestBody.LoadState)
	require.Equal(t, biz.PayloadStorageStateExternal, reqPayloads.ResponseBody.StorageState)
	require.Equal(t, biz.PayloadLoadStateNotFound, reqPayloads.ResponseBody.LoadState)
	require.Equal(t, biz.PayloadStorageStateCleared, reqPayloads.ResponseChunks.StorageState)
	require.Equal(t, biz.PayloadLoadStateCleared, reqPayloads.ResponseChunks.LoadState)

	execPayloads, err := resolver.RequestExecution().Payloads(ctx, &ent.RequestExecution{ID: exec.ID})
	require.NoError(t, err)
	require.Equal(t, biz.PayloadStorageStateDatabase, execPayloads.RequestBody.StorageState)
	require.Equal(t, biz.PayloadLoadStateLoaded, execPayloads.RequestBody.LoadState)
	require.JSONEq(t, `{"hello":"world"}`, string(execPayloads.RequestBody.Data))
	require.Equal(t, biz.PayloadStorageStateNotStored, execPayloads.ResponseBody.StorageState)
	require.Equal(t, biz.PayloadLoadStateNotStored, execPayloads.ResponseBody.LoadState)
	require.Equal(t, biz.PayloadStorageStateExternalPending, execPayloads.ResponseChunks.StorageState)
	require.Equal(t, biz.PayloadLoadStatePending, execPayloads.ResponseChunks.LoadState)
}
