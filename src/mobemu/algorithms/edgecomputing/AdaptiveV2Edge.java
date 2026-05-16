package mobemu.algorithms.edgecomputing;

import java.util.Iterator;
import mobemu.node.Context;
import mobemu.node.Node;

/**
 * Second-generation adaptive architecture. Each node carries the union of state
 * from the other architectures and chooses a path per encounter:
 *
 *  1. Worker meets master  → Master-Worker upload + assignment (centralized,
 *                            lowest latency when reachable).
 *  2. Master meets master  → MW state gossip (quorum coherence).
 *  3. Worker meets worker  → Distributed-queue deposit at shard holders,
 *                            then opportunistic steal from peer shards we don't hold,
 *                            then P2P negotiation on whatever pending tasks remain.
 *  4. Urgency self-admit   → safety net for tasks whose deadline is approaching
 *                            and no encounter has carried them off.
 *
 * State is composed via {@link MasterCoordinator} (for master-capable nodes) and
 * {@link ShardReplica} (always — every node may hold shards). Scoring and the
 * urgency-self-admit safety net live on {@link EdgeNodeBase}, so this class is
 * just an encounter dispatcher.
 *
 * Expected behavior:
 *  - With static-AP masters reachable → tasks funnel through the MW path; matches
 *    {@code QuorumMW+APs} on latency.
 *  - With masters unreachable → DistQueue/P2P paths execute; matches DistQueue.
 *  - With both unreachable → urgency self-admit at the owner.
 *
 * @author cciulacu
 */
public class AdaptiveV2Edge extends EdgeNodeBase {

    private final boolean isMaster;
    private final MasterCoordinator master;
    private final ShardReplica replica;

    public AdaptiveV2Edge(int id, int nodes, Context context, boolean[] socialNetwork,
                          int dataMemorySize, int exchangeHistorySize, long seed,
                          long traceStart, long traceEnd, ResourceProfile resourceProfile,
                          boolean isMaster, int numShards, int replicationFactor,
                          EdgeComputingStats stats) {
        super(id, nodes, context, socialNetwork, dataMemorySize, exchangeHistorySize,
                seed, traceStart, traceEnd, resourceProfile, stats);
        this.isMaster = isMaster;
        this.master = isMaster ? new MasterCoordinator(stats) : null;
        this.replica = new ShardReplica(id, nodes, numShards, replicationFactor, stats);
    }

    @Override
    public String getName() {
        return "Adaptive v2 Edge Computing";
    }

    /** Masters self-execute their own queue; workers defer to encounters. */
    @Override
    protected boolean autoPlaceLocally() {
        return isMaster;
    }

    @Override
    protected void onTick(long currentTime, long sampleTime) {
        super.onTick(currentTime, sampleTime);
        if (isMaster) return;

        replica.absorbOwnArrivals(unsubmittedTasks);
        urgencySelfAdmit(currentTime, SELF_ADMIT_BUFFER_MS);
        replica.urgencyClaim(currentTime, this, SELF_ADMIT_BUFFER_MS);
    }

    @Override
    protected void onDataExchange(Node encounteredNode, long contactDuration, long currentTime) {
        if (!(encounteredNode instanceof AdaptiveV2Edge)) return;
        AdaptiveV2Edge peer = (AdaptiveV2Edge) encounteredNode;

        if (this.isMaster && peer.isMaster) {
            master.gossipWith(peer.master);
            return;
        }
        if (this.isMaster && !peer.isMaster) {
            master.ingestWorker(peer);
            master.assignToWorker(peer, contactDuration, currentTime);
            return;
        }
        if (!this.isMaster && peer.isMaster) {
            return; // master drives the exchange
        }

        // Both workers — DistQueue first (cheaper handoff to a dedicated holder),
        // then P2P negotiation for anything still pending.
        replica.gossipWith(peer.replica);
        long remaining = replica.depositPendingAt(unsubmittedTasks, peer.replica, contactDuration);
        remaining = replica.stealFromPeerShards(peer.replica, peer, this, remaining);
        p2pNegotiate(peer, remaining);
    }

    private void p2pNegotiate(AdaptiveV2Edge peer, long remainingContact) {
        Iterator<EdgeTask> it = unsubmittedTasks.iterator();
        while (it.hasNext()) {
            EdgeTask task = it.next();
            long transferMs = task.getTransferDuration(LINK_SPEED_MBPS);
            if (transferMs > remainingContact) continue;
            if (!peer.getResourceProfile().canAcceptTask(task)) continue;

            double selfScore = contextScore(task, this);
            double peerScore = contextScore(task, peer);
            if (peerScore <= selfScore + HANDOFF_MARGIN) continue;

            it.remove();
            peer.acceptAssignment(task);
            task.incrementHops();

            if (peer.localData.containsKey(task.getRequiredDataId())) stats.dataLocalityHits++;
            stats.tasksOffloaded++;
            stats.dataTransfers++;
            stats.totalDataTransferredMB += task.getInputDataSize();
            remainingContact -= transferMs;
        }
    }

    public boolean isMaster() { return isMaster; }
}
