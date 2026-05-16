package mobemu.algorithms.edgecomputing;

import java.util.*;
import mobemu.node.Node;
import mobemu.parsers.UPB;
import mobemu.trace.Parser;
import mobemu.trace.Trace;
import mobemu.node.Context;
import mobemu.trace.Contact;

/**
 * Shared helpers used by both the demo runner ({@link EdgeComputingSimulation})
 * and the experiment sweep ({@link EdgeComputingSweep}).
 *
 * Centralizes:
 *  - parser construction (each run needs a fresh trace; {@code Node.runTrace} mutates it)
 *  - workload generation (profiles + pre-placed data + scheduled tasks)
 *  - master-selection strategies
 *  - per-architecture run drivers
 *
 * Static state in {@link EdgeTask} / {@link EdgeData} (id counters) is reset inside
 * each run so id sequences don't leak between architectures.
 */
public final class EdgeComputingRunner {

    public enum Skew { UNIFORM, ZIPF }

    public enum MasterPick {
        /** Use the first edge-server-class profile assigned by the workload RNG. */
        DEFAULT,
        /** Pick the node that participates in the most contacts in the trace. */
        HIGH_CENTRALITY,
        /** Pick the node that participates in the fewest contacts (worst case). */
        LOW_CENTRALITY
    }

    public static final int DEFAULT_TASKS_PER_NODE = 20;
    public static final int DEFAULT_DATA_ITEMS = 30;
    public static final long DEFAULT_DEADLINE_MS = 6L * 60L * 60L * 1000L; // 6 hours
    public static final int DEFAULT_REPLICATION_FACTOR = 3;
    public static final int DEFAULT_QUORUM_SIZE = 3;
    /** Mobile-node-to-static-AP rendezvous interval (matches WiFi check-in cadence). */
    public static final long DEFAULT_AP_CONTACT_INTERVAL_MS = 4L * 60L * 60L * 1000L; // 4h
    /** How long an AP rendezvous lasts. */
    public static final long DEFAULT_AP_CONTACT_DURATION_MS = 5L * 60L * 1000L; // 5 min
    /** Static-AP backbone gossip interval. */
    public static final long DEFAULT_AP_BACKBONE_INTERVAL_MS = 60L * 60L * 1000L; // 1h
    public static final long DEFAULT_AP_BACKBONE_DURATION_MS = 60L * 1000L; // 1 min

    private static final int DATA_MEMORY = 10000;
    private static final int EXCHANGE_HISTORY = 100;
    private static final double TABLET_PROB = 0.25;
    private static final double EDGE_SERVER_PROB = 0.05;
    private static final double ZIPF_ALPHA = 1.0;

    private EdgeComputingRunner() {}

    // ===== Parser =====

    public static Parser newParser() {
        return new UPB(UPB.UpbTrace.UPB2011);
    }

    // ===== Workload =====

    public static final class TaskPlan {
        public final List<ResourceProfile> profiles;
        public final List<DataSpec> dataSpecs;
        public final List<TaskSpec> taskSpecs;
        public final int tasksPerNode;
        TaskPlan(List<ResourceProfile> profiles, List<DataSpec> dataSpecs,
                 List<TaskSpec> taskSpecs, int tasksPerNode) {
            this.profiles = profiles;
            this.dataSpecs = dataSpecs;
            this.taskSpecs = taskSpecs;
            this.tasksPerNode = tasksPerNode;
        }
    }

    public static final class DataSpec {
        public final int ownerId; public final double sizeMB;
        public final int topicTag; public final long creationTime;
        DataSpec(int ownerId, double sizeMB, int topicTag, long creationTime) {
            this.ownerId = ownerId; this.sizeMB = sizeMB;
            this.topicTag = topicTag; this.creationTime = creationTime;
        }
    }

    public static final class TaskSpec {
        public final int ownerId; public final EdgeTask.TaskSize size;
        public final long creationTime; public final long deadline;
        public final int requiredDataId;
        TaskSpec(int ownerId, EdgeTask.TaskSize size, long creationTime,
                 long deadline, int requiredDataId) {
            this.ownerId = ownerId; this.size = size;
            this.creationTime = creationTime; this.deadline = deadline;
            this.requiredDataId = requiredDataId;
        }
    }

    public static TaskPlan generateWorkload(int numNodes, long traceStart, long traceEnd,
                                            long seed, int tasksPerNode, int dataItems,
                                            long deadlineMs, Skew skew) {
        Random rng = new Random(seed);

        List<ResourceProfile> profiles = new ArrayList<>(numNodes);
        for (int i = 0; i < numNodes; i++) {
            double r = rng.nextDouble();
            if (r < EDGE_SERVER_PROB) profiles.add(ResourceProfile.edgeServer());
            else if (r < EDGE_SERVER_PROB + TABLET_PROB) profiles.add(ResourceProfile.tablet());
            else profiles.add(ResourceProfile.smartphone());
        }

        List<DataSpec> dataSpecs = new ArrayList<>(dataItems);
        for (int d = 0; d < dataItems; d++) {
            int owner = rng.nextInt(numNodes);
            double sizeMB = 1 + rng.nextInt(10);
            int topic = rng.nextInt(5);
            dataSpecs.add(new DataSpec(owner, sizeMB, topic, traceStart));
        }

        double[] zipfCdf = (skew == Skew.ZIPF) ? buildZipfCdf(dataItems) : null;

        List<TaskSpec> taskSpecs = new ArrayList<>(numNodes * tasksPerNode);
        EdgeTask.TaskSize[] sizes = EdgeTask.TaskSize.values();
        long span = traceEnd - traceStart;
        for (int owner = 0; owner < numNodes; owner++) {
            for (int t = 0; t < tasksPerNode; t++) {
                long creation = traceStart + (long) (rng.nextDouble() * span);
                long deadline = creation + deadlineMs;
                EdgeTask.TaskSize size = sizes[rng.nextInt(sizes.length)];
                int reqData;
                if (rng.nextDouble() < 0.7) {
                    reqData = (zipfCdf == null)
                            ? rng.nextInt(dataItems)
                            : sampleFromCdf(zipfCdf, rng);
                } else {
                    reqData = -1;
                }
                taskSpecs.add(new TaskSpec(owner, size, creation, deadline, reqData));
            }
        }

        return new TaskPlan(profiles, dataSpecs, taskSpecs, tasksPerNode);
    }

    private static double[] buildZipfCdf(int n) {
        double[] cdf = new double[n];
        double sum = 0;
        for (int k = 0; k < n; k++) sum += 1.0 / Math.pow(k + 1, ZIPF_ALPHA);
        double cumulative = 0;
        for (int k = 0; k < n; k++) {
            cumulative += (1.0 / Math.pow(k + 1, ZIPF_ALPHA)) / sum;
            cdf[k] = cumulative;
        }
        return cdf;
    }

    private static int sampleFromCdf(double[] cdf, Random rng) {
        double u = rng.nextDouble();
        for (int i = 0; i < cdf.length; i++) {
            if (u <= cdf[i]) return i;
        }
        return cdf.length - 1;
    }

    // ===== Master selection =====

    public static int pickMaster(Trace trace, List<ResourceProfile> profiles, MasterPick mode) {
        switch (mode) {
            case DEFAULT:
                for (int i = 0; i < profiles.size(); i++) {
                    if ("Edge Server".equals(profiles.get(i).getDeviceName())) return i;
                }
                return 0;
            case HIGH_CENTRALITY: return extremeContactNode(trace, profiles.size(), true);
            case LOW_CENTRALITY: return extremeContactNode(trace, profiles.size(), false);
        }
        return 0;
    }

    /**
     * Pick a quorum of size k. {@link MasterPick#HIGH_CENTRALITY} picks the top-k most
     * contacted nodes; {@link MasterPick#LOW_CENTRALITY} picks the bottom-k;
     * {@link MasterPick#DEFAULT} picks the first k edge-server profiles (falling back
     * to lower IDs to fill the quorum).
     */
    public static Set<Integer> pickQuorum(Trace trace, List<ResourceProfile> profiles,
                                          int k, MasterPick mode) {
        int n = profiles.size();
        int target = Math.min(k, n);
        switch (mode) {
            case DEFAULT: {
                LinkedHashSet<Integer> q = new LinkedHashSet<>();
                for (int i = 0; i < n && q.size() < target; i++) {
                    if ("Edge Server".equals(profiles.get(i).getDeviceName())) q.add(i);
                }
                for (int i = 0; i < n && q.size() < target; i++) q.add(i);
                return q;
            }
            case HIGH_CENTRALITY: return topKContactNodes(trace, n, target, true);
            case LOW_CENTRALITY: return topKContactNodes(trace, n, target, false);
        }
        return Collections.singleton(0);
    }

    private static LinkedHashSet<Integer> topKContactNodes(Trace trace, int numNodes,
                                                           int k, boolean maximize) {
        int[] counts = new int[numNodes];
        for (int i = 0; i < trace.getContactsCount(); i++) {
            Contact c = trace.getContactAt(i);
            counts[c.getObserver()]++;
            counts[c.getObserved()]++;
        }
        Integer[] order = new Integer[numNodes];
        for (int i = 0; i < numNodes; i++) order[i] = i;
        Arrays.sort(order, (a, b) -> maximize ? counts[b] - counts[a] : counts[a] - counts[b]);
        LinkedHashSet<Integer> q = new LinkedHashSet<>();
        for (int i = 0; i < k; i++) q.add(order[i]);
        return q;
    }

    private static int extremeContactNode(Trace trace, int numNodes, boolean maximize) {
        int[] counts = new int[numNodes];
        for (int i = 0; i < trace.getContactsCount(); i++) {
            Contact c = trace.getContactAt(i);
            counts[c.getObserver()]++;
            counts[c.getObserved()]++;
        }
        int best = 0;
        for (int i = 1; i < numNodes; i++) {
            if (maximize ? counts[i] > counts[best] : counts[i] < counts[best]) best = i;
        }
        return best;
    }

    // ===== Architecture runners =====

    public static EdgeComputingStats runMasterWorker(TaskPlan plan, MasterPick masterPick, long seed) {
        Parser parser = newParser();
        Trace trace = parser.getTraceData();
        int n = parser.getNodesNumber();
        EdgeComputingStats stats = new EdgeComputingStats("Master-Worker");
        int masterId = pickMaster(trace, plan.profiles, masterPick);

        MasterWorkerEdge[] nodes = new MasterWorkerEdge[n];
        for (int i = 0; i < n; i++) {
            nodes[i] = new MasterWorkerEdge(
                    i, n, parser.getContextData().get(i), parser.getSocialNetwork()[i],
                    DATA_MEMORY, EXCHANGE_HISTORY, seed,
                    trace.getStartTime(), trace.getEndTime(),
                    plan.profiles.get(i), i == masterId, stats);
        }
        seedTasks(nodes, plan);
        Node.runTrace(nodes, trace, false, false, seed);
        recordTasksPerNode(nodes, stats);
        return stats;
    }

    public static EdgeComputingStats runPeerToPeer(TaskPlan plan, long seed) {
        Parser parser = newParser();
        Trace trace = parser.getTraceData();
        int n = parser.getNodesNumber();
        EdgeComputingStats stats = new EdgeComputingStats("Peer-to-Peer");

        PeerToPeerEdge[] nodes = new PeerToPeerEdge[n];
        for (int i = 0; i < n; i++) {
            nodes[i] = new PeerToPeerEdge(
                    i, n, parser.getContextData().get(i), parser.getSocialNetwork()[i],
                    DATA_MEMORY, EXCHANGE_HISTORY, seed,
                    trace.getStartTime(), trace.getEndTime(),
                    plan.profiles.get(i), stats);
        }
        seedTasks(nodes, plan);
        Node.runTrace(nodes, trace, false, false, seed);
        recordTasksPerNode(nodes, stats);
        return stats;
    }

    /**
     * Quorum-MW backed by static APs (modelling the dissertation's "stable grounding"
     * components: IoT devices / WiFi APs that mobile nodes rendezvous with on a
     * predictable schedule). Static APs are master nodes beyond the mobile-id range;
     * they don't generate tasks, run on the edge-server profile, and are linked to
     * each mobile via periodic short contacts and to each other via a hourly backbone.
     */
    public static EdgeComputingStats runQuorumMasterWorkerStaticAPs(
            TaskPlan plan, int numStaticAPs, long apIntervalMs, long apDurationMs, long seed) {
        Parser parser = newParser();
        Trace trace = parser.getTraceData();
        int mobileNodes = parser.getNodesNumber();
        int totalNodes = mobileNodes + numStaticAPs;
        augmentWithStaticAPs(trace, mobileNodes, numStaticAPs, apIntervalMs, apDurationMs);

        boolean[][] socialNetwork = expandSocialNetwork(parser.getSocialNetwork(), totalNodes);
        Map<Integer, Context> contexts = expandContextMap(parser.getContextData(), totalNodes);

        EdgeComputingStats stats = new EdgeComputingStats("Quorum-MW + Static APs");

        QuorumMasterWorkerEdge[] nodes = new QuorumMasterWorkerEdge[totalNodes];
        for (int i = 0; i < mobileNodes; i++) {
            nodes[i] = new QuorumMasterWorkerEdge(
                    i, totalNodes, contexts.get(i), socialNetwork[i],
                    DATA_MEMORY, EXCHANGE_HISTORY, seed,
                    trace.getStartTime(), trace.getEndTime(),
                    plan.profiles.get(i), false, stats);
        }
        for (int k = 0; k < numStaticAPs; k++) {
            int apId = mobileNodes + k;
            nodes[apId] = new QuorumMasterWorkerEdge(
                    apId, totalNodes, contexts.get(apId), socialNetwork[apId],
                    DATA_MEMORY, EXCHANGE_HISTORY, seed,
                    trace.getStartTime(), trace.getEndTime(),
                    ResourceProfile.edgeServer(), true, stats);
        }
        seedTasks(nodes, plan);
        Node.runTrace(nodes, trace, false, false, seed);
        recordTasksPerNode(nodes, stats);
        return stats;
    }

    private static void augmentWithStaticAPs(Trace trace, int mobileNodes, int numAPs,
                                             long intervalMs, long durationMs) {
        long start = trace.getStartTime();
        long end = trace.getEndTime();
        long grid = trace.getSampleTime();
        // newContact detection in Node.runTrace requires start == tick, and tick
        // increments by sampleTime — so every contact start MUST be on the grid.
        long alignedInterval = (intervalMs / grid) * grid;
        long alignedDuration = (durationMs / grid) * grid;
        long alignedBackboneInt = (DEFAULT_AP_BACKBONE_INTERVAL_MS / grid) * grid;
        long alignedBackboneDur = (DEFAULT_AP_BACKBONE_DURATION_MS / grid) * grid;

        for (int apIdx = 0; apIdx < numAPs; apIdx++) {
            int apId = mobileNodes + apIdx;
            for (int m = 0; m < mobileNodes; m++) {
                long stagger = Math.floorMod((long) apIdx * 7919L + (long) m * 7723L, alignedInterval);
                stagger = (stagger / grid) * grid;
                for (long t = start + stagger; t + alignedDuration <= end; t += alignedInterval) {
                    trace.addContact(new Contact(apId, m, t, t + alignedDuration));
                }
            }
        }

        for (int a = 0; a < numAPs; a++) {
            for (int b = a + 1; b < numAPs; b++) {
                int apA = mobileNodes + a, apB = mobileNodes + b;
                for (long t = start; t + alignedBackboneDur <= end; t += alignedBackboneInt) {
                    trace.addContact(new Contact(apA, apB, t, t + alignedBackboneDur));
                }
            }
        }

        trace.sort();
    }

    private static boolean[][] expandSocialNetwork(boolean[][] original, int newSize) {
        boolean[][] expanded = new boolean[newSize][newSize];
        for (int i = 0; i < original.length; i++) {
            System.arraycopy(original[i], 0, expanded[i], 0, original[i].length);
        }
        return expanded;
    }

    private static Map<Integer, Context> expandContextMap(Map<Integer, Context> original, int totalSize) {
        Map<Integer, Context> expanded = new HashMap<>(original);
        for (int i = original.size(); i < totalSize; i++) {
            expanded.put(i, new Context(i));
        }
        return expanded;
    }

    public static EdgeComputingStats runAdaptiveV2(TaskPlan plan, MasterPick masterPick,
                                                    int quorumSize, int replicationFactor, long seed) {
        Parser parser = newParser();
        Trace trace = parser.getTraceData();
        int n = parser.getNodesNumber();
        int numShards = Math.max(2, n / Math.max(1, replicationFactor));
        EdgeComputingStats stats = new EdgeComputingStats("Adaptive v2");
        Set<Integer> masters = pickQuorum(trace, plan.profiles, quorumSize, masterPick);

        AdaptiveV2Edge[] nodes = new AdaptiveV2Edge[n];
        for (int i = 0; i < n; i++) {
            nodes[i] = new AdaptiveV2Edge(
                    i, n, parser.getContextData().get(i), parser.getSocialNetwork()[i],
                    DATA_MEMORY, EXCHANGE_HISTORY, seed,
                    trace.getStartTime(), trace.getEndTime(),
                    plan.profiles.get(i), masters.contains(i),
                    numShards, replicationFactor, stats);
        }
        seedTasks(nodes, plan);
        Node.runTrace(nodes, trace, false, false, seed);
        recordTasksPerNode(nodes, stats);
        return stats;
    }

    public static EdgeComputingStats runAdaptiveV2StaticAPs(TaskPlan plan, int numStaticAPs,
                                                             int replicationFactor,
                                                             long apIntervalMs, long apDurationMs,
                                                             long seed) {
        Parser parser = newParser();
        Trace trace = parser.getTraceData();
        int mobileNodes = parser.getNodesNumber();
        int totalNodes = mobileNodes + numStaticAPs;
        int numShards = Math.max(2, mobileNodes / Math.max(1, replicationFactor));
        augmentWithStaticAPs(trace, mobileNodes, numStaticAPs, apIntervalMs, apDurationMs);

        boolean[][] socialNetwork = expandSocialNetwork(parser.getSocialNetwork(), totalNodes);
        Map<Integer, Context> contexts = expandContextMap(parser.getContextData(), totalNodes);
        EdgeComputingStats stats = new EdgeComputingStats("Adaptive v2 + Static APs");

        AdaptiveV2Edge[] nodes = new AdaptiveV2Edge[totalNodes];
        for (int i = 0; i < mobileNodes; i++) {
            nodes[i] = new AdaptiveV2Edge(
                    i, totalNodes, contexts.get(i), socialNetwork[i],
                    DATA_MEMORY, EXCHANGE_HISTORY, seed,
                    trace.getStartTime(), trace.getEndTime(),
                    plan.profiles.get(i), false,
                    numShards, replicationFactor, stats);
        }
        for (int k = 0; k < numStaticAPs; k++) {
            int apId = mobileNodes + k;
            nodes[apId] = new AdaptiveV2Edge(
                    apId, totalNodes, contexts.get(apId), socialNetwork[apId],
                    DATA_MEMORY, EXCHANGE_HISTORY, seed,
                    trace.getStartTime(), trace.getEndTime(),
                    ResourceProfile.edgeServer(), true,
                    numShards, replicationFactor, stats);
        }
        seedTasks(nodes, plan);
        Node.runTrace(nodes, trace, false, false, seed);
        recordTasksPerNode(nodes, stats);
        return stats;
    }

    public static EdgeComputingStats runQuorumMasterWorker(TaskPlan plan, MasterPick masterPick,
                                                            int quorumSize, long seed) {
        Parser parser = newParser();
        Trace trace = parser.getTraceData();
        int n = parser.getNodesNumber();
        EdgeComputingStats stats = new EdgeComputingStats("Quorum-MW");
        Set<Integer> masters = pickQuorum(trace, plan.profiles, quorumSize, masterPick);

        QuorumMasterWorkerEdge[] nodes = new QuorumMasterWorkerEdge[n];
        for (int i = 0; i < n; i++) {
            nodes[i] = new QuorumMasterWorkerEdge(
                    i, n, parser.getContextData().get(i), parser.getSocialNetwork()[i],
                    DATA_MEMORY, EXCHANGE_HISTORY, seed,
                    trace.getStartTime(), trace.getEndTime(),
                    plan.profiles.get(i), masters.contains(i), stats);
        }
        seedTasks(nodes, plan);
        Node.runTrace(nodes, trace, false, false, seed);
        recordTasksPerNode(nodes, stats);
        return stats;
    }

    public static EdgeComputingStats runDistributedQueue(TaskPlan plan, int replicationFactor, long seed) {
        Parser parser = newParser();
        Trace trace = parser.getTraceData();
        int n = parser.getNodesNumber();
        int numShards = Math.max(2, n / Math.max(1, replicationFactor));
        EdgeComputingStats stats = new EdgeComputingStats("Distributed Queue");

        DistributedQueueEdge[] nodes = new DistributedQueueEdge[n];
        for (int i = 0; i < n; i++) {
            nodes[i] = new DistributedQueueEdge(
                    i, n, parser.getContextData().get(i), parser.getSocialNetwork()[i],
                    DATA_MEMORY, EXCHANGE_HISTORY, seed,
                    trace.getStartTime(), trace.getEndTime(),
                    plan.profiles.get(i), numShards, replicationFactor, stats);
        }
        seedTasks(nodes, plan);
        Node.runTrace(nodes, trace, false, false, seed);
        recordTasksPerNode(nodes, stats);
        return stats;
    }

    public static EdgeComputingStats runAdaptive(TaskPlan plan, MasterPick masterPick, long seed) {
        Parser parser = newParser();
        Trace trace = parser.getTraceData();
        int n = parser.getNodesNumber();
        EdgeComputingStats stats = new EdgeComputingStats("Adaptive");
        int masterId = pickMaster(trace, plan.profiles, masterPick);

        AdaptiveEdge[] nodes = new AdaptiveEdge[n];
        for (int i = 0; i < n; i++) {
            nodes[i] = new AdaptiveEdge(
                    i, n, parser.getContextData().get(i), parser.getSocialNetwork()[i],
                    DATA_MEMORY, EXCHANGE_HISTORY, seed,
                    trace.getStartTime(), trace.getEndTime(),
                    plan.profiles.get(i), i == masterId, stats);
        }
        seedTasks(nodes, plan);
        Node.runTrace(nodes, trace, false, false, seed);
        recordTasksPerNode(nodes, stats);
        return stats;
    }

    // ===== Internals =====

    private static void seedTasks(EdgeNodeBase[] nodes, TaskPlan plan) {
        EdgeTask.resetCounter();
        EdgeData.resetCounter();

        for (DataSpec spec : plan.dataSpecs) {
            EdgeData data = new EdgeData(spec.ownerId, spec.sizeMB, spec.topicTag, spec.creationTime);
            nodes[spec.ownerId].addLocalData(data);
        }
        for (TaskSpec spec : plan.taskSpecs) {
            EdgeTask task = new EdgeTask(spec.ownerId, spec.size, spec.creationTime,
                    spec.deadline, spec.requiredDataId);
            nodes[spec.ownerId].scheduleTask(task);
        }
    }

    private static void recordTasksPerNode(EdgeNodeBase[] nodes, EdgeComputingStats stats) {
        for (EdgeNodeBase node : nodes) {
            stats.recordNodeTaskCount(node.getTotalTasksExecuted());
        }
    }
}
