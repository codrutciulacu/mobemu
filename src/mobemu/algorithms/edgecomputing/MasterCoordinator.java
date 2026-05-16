package mobemu.algorithms.edgecomputing;

import java.util.*;

/**
 * Encapsulates the Master-Worker coordinator state and protocol so it can be
 * composed by any master-capable node ({@link QuorumMasterWorkerEdge},
 * {@link AdaptiveV2Edge}, ...).
 *
 * Responsibilities:
 *  - Hold the global task queue, worker resource/data/load snapshots, and the
 *    tombstone set used to prevent duplicate assignments across multiple masters.
 *  - Ingest a worker on contact: refresh snapshots, drain its pending tasks.
 *  - Assign queued tasks back to the contacting worker, bounded by the contact
 *    window, worker capacity, and a transfer budget.
 *  - Gossip state with another master to keep the quorum's view consistent.
 *
 * The assignment policy is intentionally non-greedy ("first reachable worker that
 * can accept") because greedy "best-known" selection caused starvation under both
 * sparse and dense contact regimes — see the discussion in
 * {@link QuorumMasterWorkerEdge}.
 */
public class MasterCoordinator {

    public final TreeSet<EdgeTask> globalTaskQueue = new TreeSet<>();
    public final Map<Integer, ResourceProfile> workerProfiles = new HashMap<>();
    public final Map<Integer, Set<Integer>> workerDataMap = new HashMap<>();
    public final Map<Integer, Integer> workerLoad = new HashMap<>();
    public final Set<Integer> tombstones = new HashSet<>();
    private final EdgeComputingStats stats;

    public MasterCoordinator(EdgeComputingStats stats) {
        this.stats = stats;
    }

    /** Refresh the master's snapshot of a worker and slurp its pending tasks. */
    public void ingestWorker(EdgeNodeBase worker) {
        workerProfiles.put(worker.getId(), worker.getResourceProfile());
        workerDataMap.put(worker.getId(), new HashSet<>(worker.getLocalDataIds()));
        workerLoad.put(worker.getId(), worker.getExecutingCount());

        for (EdgeTask task : worker.drainPendingTasks()) {
            if (!tombstones.contains(task.getId())) {
                globalTaskQueue.add(task);
            }
        }
    }

    /** Assign queued tasks to the contacting worker. Returns leftover contact time. */
    public long assignToWorker(EdgeNodeBase worker, long contactDuration, long currentTime) {
        long remaining = contactDuration;
        Iterator<EdgeTask> it = globalTaskQueue.iterator();
        while (it.hasNext()) {
            EdgeTask task = it.next();

            if (tombstones.contains(task.getId())) { it.remove(); continue; }
            if (task.isExpired(currentTime)) {
                stats.tasksExpired++;
                it.remove();
                continue;
            }

            long transferMs = task.getTransferDuration(EdgeNodeBase.LINK_SPEED_MBPS);
            if (transferMs > remaining) continue;
            if (!worker.getResourceProfile().canAcceptTask(task)) continue;

            it.remove();
            tombstones.add(task.getId());
            worker.acceptAssignment(task);
            task.incrementHops();

            if (workerDataMap.get(worker.getId()).contains(task.getRequiredDataId())) {
                stats.dataLocalityHits++;
            }
            stats.tasksOffloaded++;
            stats.dataTransfers++;
            stats.totalDataTransferredMB += task.getInputDataSize();
            remaining -= transferMs;
            workerLoad.merge(worker.getId(), 1, Integer::sum);
        }
        return remaining;
    }

    /** Merge another master's state into ours. The reverse direction runs on the peer. */
    public void gossipWith(MasterCoordinator peer) {
        tombstones.addAll(peer.tombstones);

        for (EdgeTask t : peer.globalTaskQueue) {
            if (!tombstones.contains(t.getId())) globalTaskQueue.add(t);
        }
        globalTaskQueue.removeIf(t -> tombstones.contains(t.getId()));

        for (Map.Entry<Integer, ResourceProfile> e : peer.workerProfiles.entrySet()) {
            workerProfiles.putIfAbsent(e.getKey(), e.getValue());
        }
        for (Map.Entry<Integer, Set<Integer>> e : peer.workerDataMap.entrySet()) {
            workerDataMap.merge(e.getKey(), new HashSet<>(e.getValue()),
                    (a, b) -> { a.addAll(b); return a; });
        }
        for (Map.Entry<Integer, Integer> e : peer.workerLoad.entrySet()) {
            workerLoad.merge(e.getKey(), e.getValue(), Math::max);
        }
    }
}
