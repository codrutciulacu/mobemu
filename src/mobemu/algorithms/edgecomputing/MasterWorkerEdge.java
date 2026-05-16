package mobemu.algorithms.edgecomputing;

import java.util.*;
import mobemu.node.Context;
import mobemu.node.Node;

/**
 * Master-Worker architecture for context-aware data and task placement in edge computing.
 *
 * One designated node acts as the master/coordinator. Workers do NOT execute their own
 * tasks autonomously — they upload pending tasks plus a status snapshot when they meet
 * the master, and only execute what the master assigns back. Worker-meets-worker is
 * a no-op in this phase (data-only exchange may be added later).
 *
 * Assignment scoring combines: resource availability, data-locality, and current load.
 * The master assigns to the worker it is currently in contact with if (a) the worker
 * can accept the task, (b) input-data transfer fits in the contact window, and
 * (c) the worker is the best-known candidate for that task.
 *
 * @author cciulacu
 */
public class MasterWorkerEdge extends EdgeNodeBase {

    /** Bluetooth-class p2p link speed (MB/s), matching the value used in DropComputing. */
    private static final double LINK_SPEED_MBPS = 3.0;
    private static final double LOCALITY_BONUS = 0.5;
    private static final double LOAD_PENALTY = 0.05;

    private final boolean isMaster;

    // Master-only global view of the worker fleet.
    private final TreeSet<EdgeTask> globalTaskQueue;
    private final Map<Integer, ResourceProfile> workerProfiles;
    private final Map<Integer, Set<Integer>> workerDataMap;
    private final Map<Integer, Integer> workerLoad;

    public MasterWorkerEdge(int id, int nodes, Context context, boolean[] socialNetwork,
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
        return "Master-Worker Edge Computing";
    }

    /** Workers wait for assignments; only the master self-executes its own tasks. */
    @Override
    protected boolean autoPlaceLocally() {
        return isMaster;
    }

    @Override
    protected void onDataExchange(Node encounteredNode, long contactDuration, long currentTime) {
        if (!(encounteredNode instanceof MasterWorkerEdge)) return;
        MasterWorkerEdge peer = (MasterWorkerEdge) encounteredNode;

        // The protocol is master-driven. The worker side of the exchange is a no-op —
        // this also prevents double-handling, since Node.exchangeData invokes
        // onDataExchange on both endpoints of a contact.
        if (!isMaster || peer.isMaster) return;

        ingestWorkerStatus(peer);
        assignTasksToContactingWorker(peer, contactDuration, currentTime);
    }

    private void ingestWorkerStatus(MasterWorkerEdge worker) {
        workerProfiles.put(worker.getId(), worker.getResourceProfile());
        workerDataMap.put(worker.getId(), new HashSet<>(worker.getLocalDataIds()));
        workerLoad.put(worker.getId(), worker.getExecutingCount());

        List<EdgeTask> uploaded = worker.drainPendingTasks();
        if (!uploaded.isEmpty()) {
            globalTaskQueue.addAll(uploaded);
        }
    }

    private void assignTasksToContactingWorker(MasterWorkerEdge worker,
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

    /**
     * True if {@code candidateId} scores at least as well as every other worker the
     * master currently knows about. With sparse contacts, ties (incl. the common case
     * of identical resource profiles) resolve in favor of the contacting worker —
     * holding tasks for an unreachable "best" peer would just stall the queue.
     */
    private boolean isBestKnownCandidate(EdgeTask task, int candidateId) {
        double candidateScore = score(task, candidateId);
        for (int otherId : workerProfiles.keySet()) {
            if (otherId == candidateId) continue;
            if (score(task, otherId) > candidateScore) return false;
        }
        return true;
    }

    private double score(EdgeTask task, int workerId) {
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

    public boolean isMaster() { return isMaster; }
}