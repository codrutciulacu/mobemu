package mobemu.algorithms.edgecomputing;

import mobemu.node.Context;
import mobemu.node.Node;

/**
 * Distributed-queue architecture: no master, no purely-local decisions. State and
 * protocol live in {@link ShardReplica}; this class is just the dispatching shell.
 *
 * Execution paths:
 *  - Holders that score well claim tasks via {@link ShardReplica#urgencyClaim} as
 *    a deadline approaches.
 *  - On encounter, a passing node deposits pending tasks into peer shards and
 *    steals from peer shards it doesn't hold when it outscores the holder.
 *
 * Compared to MW the queue has no single point of failure; compared to P2P each
 * task is visible to multiple replicas so placement uses more than one local view.
 *
 * @author cciulacu
 */
public class DistributedQueueEdge extends EdgeNodeBase {

    private final ShardReplica replica;

    public DistributedQueueEdge(int id, int nodes, Context context, boolean[] socialNetwork,
                                int dataMemorySize, int exchangeHistorySize, long seed,
                                long traceStart, long traceEnd, ResourceProfile resourceProfile,
                                int numShards, int replicationFactor, EdgeComputingStats stats) {
        super(id, nodes, context, socialNetwork, dataMemorySize, exchangeHistorySize,
                seed, traceStart, traceEnd, resourceProfile, stats);
        this.replica = new ShardReplica(id, nodes, numShards, replicationFactor, stats);
    }

    @Override
    public String getName() {
        return "Distributed Queue Edge Computing";
    }

    @Override
    protected boolean autoPlaceLocally() {
        return false;
    }

    @Override
    protected void onTick(long currentTime, long sampleTime) {
        super.onTick(currentTime, sampleTime);
        replica.absorbOwnArrivals(unsubmittedTasks);
        urgencySelfAdmit(currentTime, SELF_ADMIT_BUFFER_MS);
        replica.urgencyClaim(currentTime, this, SELF_ADMIT_BUFFER_MS);
    }

    @Override
    protected void onDataExchange(Node encounteredNode, long contactDuration, long currentTime) {
        if (!(encounteredNode instanceof DistributedQueueEdge)) return;
        DistributedQueueEdge peer = (DistributedQueueEdge) encounteredNode;

        replica.gossipWith(peer.replica);
        long remaining = replica.depositPendingAt(unsubmittedTasks, peer.replica, contactDuration);
        replica.stealFromPeerShards(peer.replica, peer, this, remaining);
    }
}
