package mobemu.algorithms.edgecomputing;

import java.util.*;

/**
 * Encapsulates the distributed-queue shard-holder state so it can be composed by
 * {@link DistributedQueueEdge} and {@link AdaptiveV2Edge}. A node holds a fixed
 * set of shards determined by rendezvous (HRW) hashing over the global node set;
 * tasks land in the shard {@code id(taskId) mod numShards}.
 *
 * Responsibilities:
 *  - Compute and own the shards held by a given node.
 *  - Hold per-shard task queues and a tombstone set for anti-duplication.
 *  - Absorb a node's own arrivals into the appropriate shard queue.
 *  - On encounter: gossip tombstones, merge co-held shards, deposit pending
 *    tasks at peers that hold the right shard, and opportunistically steal
 *    tasks from peer shards we don't hold when we outscore the holder.
 *  - Pull urgent tasks out of held shards into local execution as a safety net.
 */
public class ShardReplica {

    public final int numShards;
    public final int replicationFactor;
    public final Set<Integer> shardsHeld;
    /** Shards for which THIS node is the highest-ranked holder. Only the primary
     *  urgency-claims, so co-holders don't double-execute the same task. */
    public final Set<Integer> shardsPrimary;
    public final Map<Integer, TreeSet<EdgeTask>> shardQueues = new HashMap<>();
    public final Set<Integer> tombstones = new HashSet<>();
    private final EdgeComputingStats stats;

    public ShardReplica(int nodeId, int totalNodes, int numShards,
                        int replicationFactor, EdgeComputingStats stats) {
        this.numShards = numShards;
        this.replicationFactor = replicationFactor;
        this.shardsHeld = computeShardsHeld(nodeId, totalNodes, numShards, replicationFactor);
        this.shardsPrimary = computePrimaryShards(nodeId, totalNodes, shardsHeld);
        for (int s : shardsHeld) shardQueues.put(s, new TreeSet<>());
        this.stats = stats;
    }

    private static Set<Integer> computePrimaryShards(int nodeId, int totalNodes, Set<Integer> held) {
        Set<Integer> primary = new HashSet<>();
        for (int shard : held) {
            long myScore = rendezvousScore(shard, nodeId);
            boolean isTop = true;
            for (int n = 0; n < totalNodes; n++) {
                if (n == nodeId) continue;
                long score = rendezvousScore(shard, n);
                if (score > myScore || (score == myScore && n < nodeId)) { isTop = false; break; }
            }
            if (isTop) primary.add(shard);
        }
        return primary;
    }

    public int shardOf(int taskId) {
        return Math.floorMod(taskId, numShards);
    }

    /** Move any unsubmitted tasks anchored to a shard we hold into the shard queue. */
    public void absorbOwnArrivals(List<EdgeTask> unsubmittedTasks) {
        Iterator<EdgeTask> it = unsubmittedTasks.iterator();
        while (it.hasNext()) {
            EdgeTask t = it.next();
            int s = shardOf(t.getId());
            if (shardsHeld.contains(s)) {
                shardQueues.get(s).add(t);
                it.remove();
            }
        }
    }

    /** Gossip tombstones and merge co-held shards. Symmetric: peer does the reverse. */
    public void gossipWith(ShardReplica peer) {
        tombstones.addAll(peer.tombstones);
        pruneTombstoned();
        for (int s : shardsHeld) {
            if (!peer.shardsHeld.contains(s)) continue;
            TreeSet<EdgeTask> mine = shardQueues.get(s);
            for (EdgeTask t : peer.shardQueues.get(s)) {
                if (!tombstones.contains(t.getId())) mine.add(t);
            }
        }
    }

    /**
     * Deposit my pending tasks at this peer for any shard the peer holds.
     * Returns the leftover contact time after data transfers.
     */
    public long depositPendingAt(List<EdgeTask> unsubmittedTasks, ShardReplica peer,
                                  long contactDuration) {
        long remaining = contactDuration;
        Iterator<EdgeTask> it = unsubmittedTasks.iterator();
        while (it.hasNext()) {
            EdgeTask task = it.next();
            int s = shardOf(task.getId());
            if (!peer.shardsHeld.contains(s)) continue;
            long transferMs = task.getTransferDuration(EdgeNodeBase.LINK_SPEED_MBPS);
            if (transferMs > remaining) continue;
            peer.shardQueues.get(s).add(task);
            it.remove();
            stats.dataTransfers++;
            stats.totalDataTransferredMB += task.getInputDataSize();
            remaining -= transferMs;
        }
        return remaining;
    }

    /**
     * Steal tasks from shard queues the peer holds (and we don't) when this node
     * outscores the peer by {@link EdgeNodeBase#HANDOFF_MARGIN}. Claimed tasks are
     * executed locally on {@code me}.
     */
    public long stealFromPeerShards(ShardReplica peerReplica, EdgeNodeBase peerNode,
                                     EdgeNodeBase me, long contactDuration) {
        long remaining = contactDuration;
        for (int s : peerReplica.shardsHeld) {
            if (shardsHeld.contains(s)) continue;
            TreeSet<EdgeTask> q = peerReplica.shardQueues.get(s);
            Iterator<EdgeTask> qit = q.iterator();
            while (qit.hasNext()) {
                EdgeTask task = qit.next();
                if (tombstones.contains(task.getId())) { qit.remove(); continue; }

                long transferMs = task.getTransferDuration(EdgeNodeBase.LINK_SPEED_MBPS);
                if (transferMs > remaining) continue;
                if (!me.getResourceProfile().canAcceptTask(task)) continue;

                double selfScore = EdgeNodeBase.contextScore(task, me);
                double peerScore = EdgeNodeBase.contextScore(task, peerNode);
                if (selfScore <= peerScore + EdgeNodeBase.HANDOFF_MARGIN) continue;

                qit.remove();
                tombstones.add(task.getId());
                peerReplica.tombstones.add(task.getId());
                me.acceptAssignment(task);
                task.incrementHops();
                if (me.peekLocalData().containsKey(task.getRequiredDataId())) stats.dataLocalityHits++;
                stats.tasksOffloaded++;
                stats.dataTransfers++;
                stats.totalDataTransferredMB += task.getInputDataSize();
                remaining -= transferMs;
            }
        }
        return remaining;
    }

    /** Pull urgent tasks from held shard queues into me's execution as a safety net. */
    public void urgencyClaim(long currentTime, EdgeNodeBase me, long bufferMs) {
        // Tiered timing by rank: primary triggers at bufferMs, secondary at bufferMs/2,
        // tertiary at bufferMs/4 — so the primary gets first dibs but lower-ranked
        // co-holders take over as deadline approaches. Eventually-consistent: under
        // partition the tail of duplicate executions is bounded by the primary's reach,
        // not eliminated.
        for (Map.Entry<Integer, TreeSet<EdgeTask>> entry : shardQueues.entrySet()) {
            int shard = entry.getKey();
            long scaledBuffer = shardsPrimary.contains(shard) ? bufferMs : bufferMs / 2;
            TreeSet<EdgeTask> q = entry.getValue();
            Iterator<EdgeTask> it = q.iterator();
            while (it.hasNext()) {
                EdgeTask task = it.next();
                if (tombstones.contains(task.getId())) { it.remove(); continue; }
                long slack = task.getDeadline() - currentTime;
                if (slack <= scaledBuffer && me.getResourceProfile().canAcceptTask(task)) {
                    me.acceptAssignment(task);
                    tombstones.add(task.getId());
                    it.remove();
                    stats.tasksExecutedLocally++;
                }
            }
        }
    }

    private void pruneTombstoned() {
        for (TreeSet<EdgeTask> q : shardQueues.values()) {
            q.removeIf(t -> tombstones.contains(t.getId()));
        }
    }

    public static Set<Integer> computeShardsHeld(int nodeId, int totalNodes,
                                                 int numShards, int replication) {
        Set<Integer> held = new HashSet<>();
        int r = Math.min(replication, totalNodes);
        for (int shard = 0; shard < numShards; shard++) {
            long myScore = rendezvousScore(shard, nodeId);
            int higher = 0;
            for (int n = 0; n < totalNodes; n++) {
                if (n == nodeId) continue;
                long score = rendezvousScore(shard, n);
                if (score > myScore || (score == myScore && n < nodeId)) higher++;
            }
            if (higher < r) held.add(shard);
        }
        return held;
    }

    private static long rendezvousScore(int shard, int nodeId) {
        long h = (long) shard * 2654435761L ^ (long) nodeId * 374761393L;
        h ^= h >>> 16;
        h *= 1540483477L;
        h ^= h >>> 16;
        return h & 0x7FFFFFFFFFFFFFFFL;
    }
}
