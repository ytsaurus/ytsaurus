package tech.ytsaurus.client;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.google.protobuf.ByteString;
import com.google.protobuf.MessageLite;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import tech.ytsaurus.client.request.GetTabletInfos;
import tech.ytsaurus.client.request.TableReplicaMode;
import tech.ytsaurus.client.request.TabletInfo;
import tech.ytsaurus.client.request.TabletInfoReplica;
import tech.ytsaurus.client.rpc.Compression;
import tech.ytsaurus.client.rpc.RpcClient;
import tech.ytsaurus.client.rpc.RpcClientRequestBuilder;
import tech.ytsaurus.client.rpc.RpcClientRequestControl;
import tech.ytsaurus.client.rpc.RpcClientResponse;
import tech.ytsaurus.client.rpc.RpcClientResponseHandler;
import tech.ytsaurus.client.rpc.RpcClientTestStubs;
import tech.ytsaurus.client.rpc.RpcOptions;
import tech.ytsaurus.client.rpc.RpcRequest;
import tech.ytsaurus.client.rpc.RpcUtil;
import tech.ytsaurus.client.rpc.YTsaurusClientAuth;
import tech.ytsaurus.client.sync.SyncYTsaurusClient;
import tech.ytsaurus.core.GUID;
import tech.ytsaurus.rpc.TResponseHeader;
import tech.ytsaurus.rpcproxy.ETableReplicaMode;
import tech.ytsaurus.rpcproxy.TReqGetTabletInfos;
import tech.ytsaurus.rpcproxy.TRspGetTabletInfos;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;

@RunWith(Parameterized.class)
public class GetTabletInfosClientTest {
    private static final long HIGH_BIT_BARRIER_TIMESTAMP = 0x800000000000002aL;

    @Parameterized.Parameter
    public boolean synchronous;

    @Parameterized.Parameters(name = "synchronous={0}")
    public static Object[][] params() {
        return new Object[][]{{false}, {true}};
    }

    @Test
    public void convertsTabletInfosAndDefaultsMissingBarrierToZero() throws Exception {
        TRspGetTabletInfos response = TRspGetTabletInfos.newBuilder()
                .addTablets(TRspGetTabletInfos.TTabletInfo.newBuilder()
                        .setTotalRowCount(12)
                        .setTrimmedRowCount(2)
                        .setLastWriteTimestamp(101)
                        .setBarrierTimestamp(HIGH_BIT_BARRIER_TIMESTAMP)
                        .addReplicas(replica("1-2-3-4", 55, ETableReplicaMode.TRM_SYNC))
                        .addReplicas(replica("5-6-7-8", 66, ETableReplicaMode.TRM_ASYNC)))
                .addTablets(TRspGetTabletInfos.TTabletInfo.newBuilder()
                        .setTotalRowCount(24)
                        .setTrimmedRowCount(3)
                        .setLastWriteTimestamp(202)
                        .setBarrierTimestamp(0))
                .addTablets(TRspGetTabletInfos.TTabletInfo.newBuilder()
                        .setTotalRowCount(36)
                        .setTrimmedRowCount(5)
                        .setLastWriteTimestamp(303)
                        .addReplicas(replica("9-a-b-c", 77, ETableReplicaMode.TRM_ASYNC)))
                .build();
        RespondingRpcClient rpcClient = new RespondingRpcClient(response);
        GetTabletInfos request = GetTabletInfos.builder()
                .setPath("//tmp/queue")
                .setTabletIndexes(List.of(2, 5, 8))
                .build();

        List<TabletInfo> result;
        try (YTsaurusClient client = new RespondingYTsaurusClient(rpcClient)) {
            result = synchronous
                    ? SyncYTsaurusClient.wrap(client).getTabletInfos(request)
                    : client.getTabletInfos(request).get(30, TimeUnit.SECONDS);
        }

        TReqGetTabletInfos body = (TReqGetTabletInfos) rpcClient.request.body;
        assertEquals(ByteString.copyFromUtf8("//tmp/queue"), body.getPath());
        assertEquals(List.of(2, 5, 8), body.getTabletIndexesList());
        assertEquals(3, result.size());
        long[] expectedBarriers = {HIGH_BIT_BARRIER_TIMESTAMP, 0, 0};
        for (int i = 0; i < result.size(); i++) {
            TRspGetTabletInfos.TTabletInfo expected = response.getTablets(i);
            TabletInfo actual = result.get(i);
            assertEquals(expected.getTotalRowCount(), actual.getTotalRowCount());
            assertEquals(expected.getTrimmedRowCount(), actual.getTrimmedRowCount());
            assertEquals(expected.getLastWriteTimestamp(), actual.getLastWriteTimestamp());
            assertEquals(expectedBarriers[i], actual.getBarrierTimestamp());
            assertEquals(expected.getReplicasCount(), actual.getTabletInfoReplicas().size());
            for (int j = 0; j < expected.getReplicasCount(); j++) {
                TRspGetTabletInfos.TTabletInfo.TReplicaInfo expectedReplica = expected.getReplicas(j);
                TabletInfoReplica actualReplica = actual.getTabletInfoReplicas().get(j);
                assertEquals(RpcUtil.fromProto(expectedReplica.getReplicaId()), actualReplica.getReplicaId());
                assertEquals(expectedReplica.getLastReplicationTimestamp(),
                        actualReplica.getLastReplicationTimestamp());
                assertEquals(expectedReplica.getMode() == ETableReplicaMode.TRM_SYNC.getNumber()
                        ? TableReplicaMode.Sync : TableReplicaMode.Async, actualReplica.getMode());
            }
        }
    }

    @Test
    public void legacyConstructorPreservesFieldsAndDefaultsBarrierToZero() {
        List<TabletInfoReplica> replicas = List.of(new TabletInfoReplica(
                GUID.valueOf("1-2-3-4"), 55, ETableReplicaMode.TRM_SYNC));
        TabletInfo info = new TabletInfo(12, 2, 101, replicas);

        assertEquals(12, info.getTotalRowCount());
        assertEquals(2, info.getTrimmedRowCount());
        assertEquals(101, info.getLastWriteTimestamp());
        assertSame(replicas, info.getTabletInfoReplicas());
        assertEquals(0, info.getBarrierTimestamp());
    }

    private static TRspGetTabletInfos.TTabletInfo.TReplicaInfo replica(
            String id, long timestamp, ETableReplicaMode mode) {
        return TRspGetTabletInfos.TTabletInfo.TReplicaInfo.newBuilder()
                .setReplicaId(RpcUtil.toProto(GUID.valueOf(id)))
                .setLastReplicationTimestamp(timestamp)
                .setMode(mode.getNumber())
                .setCurrentReplicationRowIndex(0)
                .setCommittedReplicationRowIndex(0)
                .build();
    }

    private static class RespondingYTsaurusClient extends YTsaurusClient {
        private final RpcClient rpcClient;

        RespondingYTsaurusClient(RpcClient rpcClient) {
            // No discovery or network connections: only RPC transport is replaced.
            super(new BuilderWithDefaults<>(new Builder().disableValidation()
                    .setAuth(YTsaurusClientAuth.builder().setUser("test").build())),
                    DefaultSerializationResolver.getInstance());
            this.rpcClient = rpcClient;
        }

        @Override
        protected <RequestType extends MessageLite.Builder, ResponseType extends MessageLite>
        CompletableFuture<RpcClientResponse<ResponseType>> invoke(
                RpcClientRequestBuilder<RequestType, ResponseType> builder) {
            return builder.invoke(rpcClient);
        }
    }

    private static class RespondingRpcClient extends RpcClientTestStubs.RpcClientStub {
        private final TRspGetTabletInfos response;
        private volatile RpcRequest<?> request;

        RespondingRpcClient(TRspGetTabletInfos response) {
            super("responding");
            this.response = response;
        }

        @Override
        public RpcClientRequestControl send(
                RpcClient sender,
                RpcRequest<?> request,
                RpcClientResponseHandler handler,
                RpcOptions options
        ) {
            this.request = request;
            TResponseHeader header = TResponseHeader.newBuilder()
                    .setCodec(Compression.None.getValue())
                    .build();
            handler.onResponse(this, header, List.of(response.toByteArray()));
            return () -> false;
        }
    }
}
