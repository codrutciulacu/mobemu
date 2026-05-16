package mobemu.algorithms.edgecomputing;

import java.util.*;
import mobemu.node.Context;
import mobemu.node.Node;

/**
 * Shared base class for edge-computing architectures (Master-Worker, P2P, Adaptive).
 *
 * Owns the parts of the task lifecycle that must be identical across architectures
 * so that the comparison measures only the placement policy:
 *  - task arrival (from a pre-seeded per-node arrival schedule)
 *  - local admission when resources allow
 *  - per-tick execution
 *  - deadline expiration
 *  - completion accounting on the shared {@link EdgeComputingStats}
 *
 * Architecture-specific behavior (task offloading, master coordination, peer
 * negotiation) lives in {@link #onDataExchange} in subclasses.
 */
public abstract class EdgeNodeBase extends Node {

    /** Bluetooth-class peer link speed (MB/s); matches DropComputing's constant. */
    public static final double LINK_SPEED_MBPS = 3.0;
    /** Score bonus when a candidate already holds a task's required data. */
    public static final double LOCALITY_BONUS = 0.5;
    /** Score penalty per active task on the candidate. */
    public static final double LOAD_PENALTY = 0.05;
    /** Minimum score advantage a peer needs before a task migrates. */
    public static final double HANDOFF_MARGIN = 0.1;
    /** Tasks whose deadline slack drops below this are admitted locally. */
    public static final long SELF_ADMIT_BUFFER_MS = 60L * 60L * 1000L;

    protected final ResourceProfile resourceProfile;
    protected final EdgeComputingStats stats;

    /** Tasks scheduled to arrive at this node at or after a given trace tick. */
    protected final NavigableMap<Long, List<EdgeTask>> arrivals = new TreeMap<>();
    /** Tasks that have arrived but not yet been placed (locally or offloaded). */
    protected final List<EdgeTask> unsubmittedTasks = new ArrayList<>();
    /** Tasks currently executing on this node. */
    protected final List<EdgeTask> executingTasks = new ArrayList<>();
    /** Data items physically held by this node. */
    protected final Map<Integer, EdgeData> localData = new HashMap<>();

    protected int totalTasksExecuted = 0;

    public EdgeNodeBase(int id, int nodes, Context context, boolean[] socialNetwork,
                        int dataMemorySize, int exchangeHistorySize, long seed,
                        long traceStart, long traceEnd,
                        ResourceProfile resourceProfile, EdgeComputingStats stats) {
        super(id, nodes, context, socialNetwork, dataMemorySize, exchangeHistorySize,
                seed, traceStart, traceEnd);
        this.resourceProfile = resourceProfile;
        this.stats = stats;
    }

    /** Schedule a task to be owned by this node and arrive at its creation time. */
    public void scheduleTask(EdgeTask task) {
        arrivals.computeIfAbsent(task.getCreationTime(), k -> new ArrayList<>()).add(task);
        stats.tasksGenerated++;
    }

    /** Seed a data item as locally held by this node. */
    public void addLocalData(EdgeData data) {
        localData.put(data.getId(), data);
    }

    @Override
    protected void onTick(long currentTime, long sampleTime) {
        super.onTick(currentTime, sampleTime);

        admitArrivals(currentTime);
        tryPlaceLocally(currentTime);
        advanceExecution(currentTime, sampleTime);
    }

    private void admitArrivals(long currentTime) {
        if (arrivals.isEmpty()) return;
        NavigableMap<Long, List<EdgeTask>> due = arrivals.headMap(currentTime, true);
        if (due.isEmpty()) return;
        Iterator<Map.Entry<Long, List<EdgeTask>>> it = due.entrySet().iterator();
        while (it.hasNext()) {
            unsubmittedTasks.addAll(it.next().getValue());
            it.remove();
        }
    }

    private void tryPlaceLocally(long currentTime) {
        Iterator<EdgeTask> it = unsubmittedTasks.iterator();
        while (it.hasNext()) {
            EdgeTask task = it.next();
            if (task.isExpired(currentTime)) {
                stats.tasksExpired++;
                it.remove();
                continue;
            }
            if (autoPlaceLocally() && canExecuteLocally(task)) {
                resourceProfile.allocateTask(task);
                executingTasks.add(task);
                stats.tasksExecutedLocally++;
                it.remove();
            }
        }
    }

    /**
     * Whether this node may place its own pending tasks into execution without
     * waiting for an external decision. Master-Worker overrides this to {@code false}
     * for workers (which must wait for the master's assignment).
     */
    protected boolean autoPlaceLocally() {
        return true;
    }

    /**
     * Accept a task assigned by another node (used by the Master in Master-Worker).
     * The caller is responsible for any contact-duration / transfer accounting.
     */
    public void acceptAssignment(EdgeTask task) {
        resourceProfile.allocateTask(task);
        executingTasks.add(task);
    }

    /** Drain and return tasks waiting for placement (used when uploading to a master). */
    public List<EdgeTask> drainPendingTasks() {
        List<EdgeTask> drained = new ArrayList<>(unsubmittedTasks);
        unsubmittedTasks.clear();
        return drained;
    }

    public Set<Integer> getLocalDataIds() {
        return localData.keySet();
    }

    public int getExecutingCount() {
        return executingTasks.size();
    }

    private void advanceExecution(long currentTime, long sampleTime) {
        Iterator<EdgeTask> it = executingTasks.iterator();
        while (it.hasNext()) {
            EdgeTask task = it.next();
            boolean finished = task.execute(resourceProfile, sampleTime, id);
            if (finished) {
                // The same EdgeTask reference can end up on multiple co-holders'
                // execution lists when shard-queue gossip propagates it before any
                // tombstone catches up. Only the first finisher records the result.
                if (task.getCompletionTime() == -1) {
                    task.markCompleted(currentTime);
                    stats.recordCompletion(currentTime - task.getCreationTime());
                    totalTasksExecuted++;
                }
                resourceProfile.releaseTask(task);
                it.remove();
            } else if (task.isExpired(currentTime)) {
                stats.tasksExpired++;
                resourceProfile.releaseTask(task);
                it.remove();
            }
        }
    }

    /**
     * A task can run here if there is a resource slot. Data-dependency is treated
     * as a placement signal (in offload scoring), not a hard barrier — input data
     * is assumed to travel with the task. Override if a subclass needs stricter rules.
     */
    protected boolean canExecuteLocally(EdgeTask task) {
        return resourceProfile.canAcceptTask(task);
    }

    public int getTotalTasksExecuted() { return totalTasksExecuted; }
    public ResourceProfile getResourceProfile() { return resourceProfile; }
    public EdgeComputingStats getStats() { return stats; }
    public List<EdgeTask> peekUnsubmitted() { return unsubmittedTasks; }
    public Map<Integer, EdgeData> peekLocalData() { return localData; }

    /**
     * Unified context score: higher means this node is a better executor for the
     * given task. Used by every architecture that does score-based placement.
     */
    public static double contextScore(EdgeTask task, EdgeNodeBase node, int loadOverride) {
        ResourceProfile p = node.resourceProfile;
        boolean hasData = node.localData.containsKey(task.getRequiredDataId());
        int load = loadOverride >= 0 ? loadOverride : node.getExecutingCount();
        return p.getAvailabilityScore()
                + (hasData ? LOCALITY_BONUS : 0.0)
                - LOAD_PENALTY * load;
    }

    public static double contextScore(EdgeTask task, EdgeNodeBase node) {
        return contextScore(task, node, -1);
    }

    /** Score variant for the master's view: resource + data + load come from snapshots. */
    public static double contextScoreFromSnapshot(EdgeTask task, ResourceProfile p,
                                                  Set<Integer> heldDataIds, int load) {
        if (p == null) return Double.NEGATIVE_INFINITY;
        boolean hasData = heldDataIds != null && heldDataIds.contains(task.getRequiredDataId());
        return p.getAvailabilityScore()
                + (hasData ? LOCALITY_BONUS : 0.0)
                - LOAD_PENALTY * load;
    }

    /**
     * Pull any unsubmitted task whose deadline is within {@code bufferMs} into local
     * execution if the resource can accept it. The safety net used by every
     * architecture whose workers defer to encounters.
     */
    protected void urgencySelfAdmit(long currentTime, long bufferMs) {
        Iterator<EdgeTask> it = unsubmittedTasks.iterator();
        while (it.hasNext()) {
            EdgeTask task = it.next();
            long slack = task.getDeadline() - currentTime;
            if (slack <= bufferMs && canExecuteLocally(task)) {
                resourceProfile.allocateTask(task);
                executingTasks.add(task);
                stats.tasksExecutedLocally++;
                it.remove();
            }
        }
    }
}