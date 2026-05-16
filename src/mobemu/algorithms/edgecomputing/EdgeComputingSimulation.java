package mobemu.algorithms.edgecomputing;

import mobemu.parsers.UPB;
import mobemu.trace.Parser;

/**
 * Demo runner that prints a single-seed side-by-side comparison of the three
 * architectures. For multi-cell experiments, see {@link EdgeComputingSweep}.
 *
 * @author cciulacu
 */
public class EdgeComputingSimulation {

    private static final long SEED = 0L;

    public static void main(String[] args) {
        Parser meta = EdgeComputingRunner.newParser();
        int numNodes = meta.getNodesNumber();
        long start = meta.getTraceData().getStartTime();
        long end = meta.getTraceData().getEndTime();
        double hours = (double) (end - start) / (Parser.MILLIS_PER_MINUTE * 60);

        System.out.println("========================================");
        System.out.println("Edge Computing Architecture Comparison");
        System.out.println("========================================");
        System.out.println("Trace:    UPB 2011");
        System.out.println("Nodes:    " + numNodes);
        System.out.println("Duration: " + String.format("%.1f", hours) + "h");
        System.out.println("Contacts: " + meta.getTraceData().getContactsCount());
        System.out.println();

        EdgeComputingRunner.TaskPlan plan = EdgeComputingRunner.generateWorkload(
                numNodes, start, end, SEED,
                EdgeComputingRunner.DEFAULT_TASKS_PER_NODE,
                EdgeComputingRunner.DEFAULT_DATA_ITEMS,
                EdgeComputingRunner.DEFAULT_DEADLINE_MS,
                EdgeComputingRunner.Skew.UNIFORM);

        EdgeComputingStats mw = EdgeComputingRunner.runMasterWorker(
                plan, EdgeComputingRunner.MasterPick.DEFAULT, SEED);
        EdgeComputingStats quorum = EdgeComputingRunner.runQuorumMasterWorker(
                plan, EdgeComputingRunner.MasterPick.HIGH_CENTRALITY,
                EdgeComputingRunner.DEFAULT_QUORUM_SIZE, SEED);
        EdgeComputingStats quorumStaticAP = EdgeComputingRunner.runQuorumMasterWorkerStaticAPs(
                plan, EdgeComputingRunner.DEFAULT_QUORUM_SIZE,
                EdgeComputingRunner.DEFAULT_AP_CONTACT_INTERVAL_MS,
                EdgeComputingRunner.DEFAULT_AP_CONTACT_DURATION_MS, SEED);
        EdgeComputingStats p2p = EdgeComputingRunner.runPeerToPeer(plan, SEED);
        EdgeComputingStats adaptive = EdgeComputingRunner.runAdaptive(
                plan, EdgeComputingRunner.MasterPick.DEFAULT, SEED);
        EdgeComputingStats distQueue = EdgeComputingRunner.runDistributedQueue(
                plan, EdgeComputingRunner.DEFAULT_REPLICATION_FACTOR, SEED);
        EdgeComputingStats v2 = EdgeComputingRunner.runAdaptiveV2(
                plan, EdgeComputingRunner.MasterPick.HIGH_CENTRALITY,
                EdgeComputingRunner.DEFAULT_QUORUM_SIZE,
                EdgeComputingRunner.DEFAULT_REPLICATION_FACTOR, SEED);
        EdgeComputingStats v2APs = EdgeComputingRunner.runAdaptiveV2StaticAPs(
                plan, EdgeComputingRunner.DEFAULT_QUORUM_SIZE,
                EdgeComputingRunner.DEFAULT_REPLICATION_FACTOR,
                EdgeComputingRunner.DEFAULT_AP_CONTACT_INTERVAL_MS,
                EdgeComputingRunner.DEFAULT_AP_CONTACT_DURATION_MS, SEED);

        System.out.println("========================================");
        System.out.println("Results");
        System.out.println("========================================");
        mw.printSummary();
        quorum.printSummary();
        quorumStaticAP.printSummary();
        p2p.printSummary();
        adaptive.printSummary();
        distQueue.printSummary();
        v2.printSummary();
        v2APs.printSummary();
    }
}
