package tech.ytsaurus.client.request;

import java.util.List;
import java.util.stream.Collectors;

import tech.ytsaurus.client.rpc.RpcUtil;
import tech.ytsaurus.rpcproxy.ETableReplicaMode;
import tech.ytsaurus.rpcproxy.TRspGetTabletInfos;

public class TabletInfo {
    private final long totalRowCount;
    private final long trimmedRowCount;
    private final long lastWriteTimestamp;
    private final long barrierTimestamp;
    private final List<TabletInfoReplica> tabletInfoReplicas;

    public TabletInfo(long totalRowCount, long trimmedRowCount,
                      long lastWriteTimestamp,
                      List<TabletInfoReplica> tabletInfoReplicas) {
        this(totalRowCount, trimmedRowCount, lastWriteTimestamp, 0, tabletInfoReplicas);
    }

    private TabletInfo(long totalRowCount, long trimmedRowCount,
                       long lastWriteTimestamp, long barrierTimestamp,
                       List<TabletInfoReplica> tabletInfoReplicas) {
        this.totalRowCount = totalRowCount;
        this.trimmedRowCount = trimmedRowCount;
        this.lastWriteTimestamp = lastWriteTimestamp;
        this.barrierTimestamp = barrierTimestamp;
        this.tabletInfoReplicas = tabletInfoReplicas;
    }

    public static TabletInfo fromProto(TRspGetTabletInfos.TTabletInfo tablet) {
        List<TabletInfoReplica> replicas = tablet.getReplicasList().stream()
                .map(replica -> new TabletInfoReplica(
                        RpcUtil.fromProto(replica.getReplicaId()),
                        replica.getLastReplicationTimestamp(),
                        ETableReplicaMode.forNumber(replica.getMode())))
                .collect(Collectors.toList());
        return new TabletInfo(tablet.getTotalRowCount(), tablet.getTrimmedRowCount(),
                tablet.getLastWriteTimestamp(), tablet.getBarrierTimestamp(), replicas);
    }

    public long getTotalRowCount() {
        return totalRowCount;
    }

    public long getTrimmedRowCount() {
        return trimmedRowCount;
    }

    public long getLastWriteTimestamp() {
        return lastWriteTimestamp;
    }

    /**
     * Returns the tablet cell's barrier timestamp, or zero if unavailable.
     * For chaos-replicated tables, this is the minimum reported by synchronous queue replicas for this tablet index.
     */
    public long getBarrierTimestamp() {
        return barrierTimestamp;
    }

    public List<TabletInfoReplica> getTabletInfoReplicas() {
        return tabletInfoReplicas;
    }
}
