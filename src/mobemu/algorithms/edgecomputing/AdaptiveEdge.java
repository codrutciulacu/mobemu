package mobemu.algorithms.edgecomputing;

import java.util.*;
import mobemu.node.Context;
import mobemu.node.Node;

/**
 * Adaptive architecture: switches per-encounter between Master-Worker and P2P modes
 * using the same context signals as the standalone policies.
 *
 *  - Worker meets Master  → Master-Worker mode: worker uploads pending tasks and
 *                           status; master assigns back what fits the contact window
 *                           (load + locality + availability scoring).
 *  - Worker meets Worker  → Peer-to-Peer mode: holder iterates its own pending tasks
 *                           and hands off to the peer if peer outscores it by a margin.
 *  - Urgent task (deadline within self-admit buffer) → execute locally regardless of
 *                           which mode is active.
 *
 * The thesis contribution: a single node uses MW when it's beneficial (master
 * reachable, global view useful) and falls back to P2P when it isn't, instead of
 * committing to one architecture for the whole run.
 *
 * @author cciulacu
 */
public class AdaptiveEdge extends EdgeNodeBase {

    private static final double LINK_SPEED_MBPS = 3.0;
    private static final double LOCALITY_BONUS = 0.5;
    private static final double LOAD_PENALTY = 0.05;
    private static final double HANDOFF_MARGIN = 0.1;
    private static final long SELF_ADMIT_BUFFER_MS = 60L * 60L * 1000L;

    private final boolean isMaster;

    // Master-only global view.
    private final TreeSet<EdgeTask> globalTaskQueue;
    private final Map<Integer, ResourceProfile> workerProfiles;
    private final Map<Integer, Set<Integer>> workerDataMap;
    private final Map<Integer, Integer> workerLoad;

    public AdaptiveEdge(int id, int nodes, Context context, boolean[] socialNetwork,
                        int dataMemorySize, int exchangeHistorySize, long seed,
                        long traceStart, long traceEnd, ResourceProfile resourceProfile,
                        boolean isMaster, EdgeComputingStats stats) {
        super(id, nodes, context, socialNetwork, dataMemorySize, exchangeHistorySize,
                seed, traceStart, traceEnd, resourceProfile, stats);
        this.isMaster = isMaster;
        this.globalTaskQueue = isMaster ? new TreeSet<>() : null;
        this.workerProfiles = isMaster ? new HashMap<>() : null;
        this.workerDataMap = isMaster ? new HashMap<>() : null;
        this.workerLoad = isMaster ? new HashMap<>() : null;
    }

    @Override
    public String getName() {
        return "Adaptive Edge Computing";
    }

    /** Master self-executes own tasks; workers defer to allow MW upload or P2P offload. */
    @Override
    protected boolean autoPlaceLocally() {
        return isMaster;
    }

    @Override
    protected void onTick(long currentTime, long sampleTime) {
        super.onTick(currentTime, sampleTime);
        if (isMaster) return;

        // Urgency self-admission for workers: if no MW/P2P opportunity came, run it.
        Iterator<EdgeTask> it = unsubmittedTasks.iterator();
        while (it.hasNext()) {
            EdgeTask task = it.next();
            long slack = task.getDeadline() - currentTime;
            if (slack <= SELF_ADMIT_BUFFER_MS && canExecuteLocally(task)) {
                resourceProfile.allocateTask(task);
                executingTasks.add(task);
                stats.tasksExecutedLocally++;
                it.remove();
            }
        }
    }

    @Override
    protected void onDataExchange(Node encounteredNode, long contactDuration, long currentTime) {
        if (!(encounteredNode instanceof AdaptiveEdge)) return;
        AdaptiveEdge peer = (AdaptiveEdge) encounteredNode;

        if (this.isMaster && !peer.isMaster) {
            // Master side of a worker contact — MW protocol.
            ingestWorkerStatus(peer);
            assignTasksToContactingWorker(peer, contactDuration, currentTime);
            return;
        }
        if (!this.isMaster && peer.isMaster) {
            // Worker side of a master contact — master drives it; do nothing here.
            return;
        }
        if (this.isMaster && peer.isMaster) {
            // Shouldn't happen with a single master, but guard anyway.
            return;
        }

        // Two workers: P2P negotiation on our own unsubmitted tasks.
        negotiateWithPeer(peer, contactDuration);
    }

    // ===== Master-Worker path =====

    private void ingestWorkerStatus(AdaptiveEdge worker) {
        workerProfiles.put(worker.getId(), worker.getResourceProfile());
        workerDataMap.put(worker.getId(), new HashSet<>(worker.getLocalDataIds()));
        workerLoad.put(worker.getId(), worker.getExecutingCount());
        List<EdgeTask> uploaded = worker.drainPendingTasks();
        if (!uploaded.isEmpty()) {
            globalTaskQueue.addAll(uploaded);
        }
    }

    private void assignTasksToContactingWorker(AdaptiveEdge worker,
                                               long contactDuration, long currentTime) {
        long remainingContact = contactDuration;
        Iterator<EdgeTask> it = globalTaskQueue.iterator();
        while (it.hasNext()) {
            EdgeTask task = it.next();
            if (task.isExpired(currentTime)) {
                stats.tasksExpired++;
                it.remove();
                continue;
            }
            long transferMs = task.getTransferDuration(LINK_SPEED_MBPS);
            if (transferMs > remainingContact) continue;
            if (!worker.getResourceProfile().canAcceptTask(task)) continue;
            if (!isBestKnownCandidate(task, worker.getId())) continue;

            it.remove();
            worker.acceptAssignment(task);
            task.incrementHops();

            boolean locality = workerDataMap.get(worker.getId()).contains(task.getRequiredDataId());
            if (locality) stats.dataLocalityHits++;
            stats.tasksOffloaded++;
            stats.dataTransfers++;
            stats.totalDataTransferredMB += task.getInputDataSize();
            remainingContact -= transferMs;
            workerLoad.merge(worker.getId(), 1, Integer::sum);
        }
    }

    private boolean isBestKnownCandidate(EdgeTask task, int candidateId) {
        double candidateScore = mwScore(task, candidateId);
        for (int otherId : workerProfiles.keySet()) {
            if (otherId == candidateId) continue;
            if (mwScore(task, otherId) > candidateScore) return false;
        }
        return true;
    }

    private double mwScore(EdgeTask task, int workerId) {
        ResourceProfile prof = workerProfiles.get(workerId);
        if (prof == null) return Double.NEGATIVE_INFINITY;
        int load = workerLoad.getOrDefault(workerId, 0);
        boolean hasData = workerDataMap
                .getOrDefault(workerId, Collections.emptySet())
                .contains(task.getRequiredDataId());
        return prof.getAvailabilityScore()
                + (hasData ? LOCALITY_BONUS : 0.0)
                - LOAD_PENALTY * load;
    }

    // ===== P2P path =====

    private void negotiateWithPeer(AdaptiveEdge peer, long contactDuration) {
        long remainingContact = contactDuration;
        Iterator<EdgeTask> it = unsubmittedTasks.iterator();
        while (it.hasNext()) {
            EdgeTask task = it.next();
            long transferMs = task.getTransferDuration(LINK_SPEED_MBPS);
            if (transferMs > remainingContact) continue;
            if (!peer.getResourceProfile().canAcceptTask(task)) continue;

            double selfScore = p2pScoreFor(task, this);
            double peerScore = p2pScoreFor(task, peer);
            if (peerScore <= selfScore + HANDOFF_MARGIN) continue;

            it.remove();
            peer.acceptAssignment(task);
            task.incrementHops();

            boolean locality = peer.getLocalDataIds().contains(task.getRequiredDataId());
            if (locality) stats.dataLocalityHits++;
            stats.tasksOffloaded++;
            stats.dataTransfers++;
            stats.totalDataTransferredMB += task.getInputDataSize();
            remainingContact -= transferMs;
        }
    }

    private static double p2pScoreFor(EdgeTask task, AdaptiveEdge node) {
        boolean hasData = node.getLocalDataIds().contains(task.getRequiredDataId());
        return node.getResourceProfile().getAvailabilityScore()
                + (hasData ? LOCALITY_BONUS : 0.0)
                - LOAD_PENALTY * node.getExecutingCount();
    }

    public boolean isMaster() { return isMaster; }
}
