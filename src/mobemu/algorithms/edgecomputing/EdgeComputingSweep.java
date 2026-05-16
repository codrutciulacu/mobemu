package mobemu.algorithms.edgecomputing;

import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import mobemu.parsers.UPB;
import mobemu.trace.Parser;

/**
 * Experiment sweep over the comparison matrix:
 *  - load:   0.5x, 1x, 2x of {@link EdgeComputingRunner#DEFAULT_TASKS_PER_NODE}
 *  - skew:   data-required distribution UNIFORM vs. ZIPF(alpha=1)
 *  - master: DEFAULT (first edge server), HIGH_CENTRALITY (most-contacted node),
 *            LOW_CENTRALITY (least-contacted node)
 *  - seeds:  5 per cell
 *  - arch:   Master-Worker, Peer-to-Peer, Adaptive
 *
 * Writes one row per (cell, seed, architecture) to {@code out/sweep.csv}. Aggregate
 * downstream (e.g., pandas) — keeping raw rows lets you compute any aggregate without
 * re-running the simulation. Pure P2P does not use a master, so its rows are emitted
 * once per (load, skew, seed) with master="N/A".
 */
public class EdgeComputingSweep {

    private static final double[] LOAD_FACTORS = {0.5, 1.0, 2.0};
    private static final EdgeComputingRunner.Skew[] SKEWS = {
            EdgeComputingRunner.Skew.UNIFORM, EdgeComputingRunner.Skew.ZIPF
    };
    private static final EdgeComputingRunner.MasterPick[] MASTERS = {
            EdgeComputingRunner.MasterPick.DEFAULT,
            EdgeComputingRunner.MasterPick.HIGH_CENTRALITY,
            EdgeComputingRunner.MasterPick.LOW_CENTRALITY
    };
    private static final long[] SEEDS = {0L, 1L, 2L, 3L, 4L};
    private static final String OUTPUT_PATH = "out/sweep.csv";

    public static void main(String[] args) throws IOException {
        Parser meta = EdgeComputingRunner.newParser();
        int numNodes = meta.getNodesNumber();
        long traceStart = meta.getTraceData().getStartTime();
        long traceEnd = meta.getTraceData().getEndTime();

        File out = new File(OUTPUT_PATH);
        File parent = out.getParentFile();
        if (parent != null && !parent.exists() && !parent.mkdirs()) {
            throw new IOException("Could not create directory " + parent);
        }

        int totalRuns = countTotalRuns();
        int done = 0;
        long startMs = System.currentTimeMillis();

        try (PrintWriter csv = new PrintWriter(out)) {
            csv.println("architecture,load,skew,master,seed,tasks_generated,tasks_completed,"
                    + "tasks_expired,completion_rate,expiration_rate,offloading_rate,"
                    + "data_locality_rate,avg_latency_ms,load_balance_stddev,data_transferred_mb");

            for (double load : LOAD_FACTORS) {
                int tasksPerNode = Math.max(1,
                        (int) Math.round(EdgeComputingRunner.DEFAULT_TASKS_PER_NODE * load));
                for (EdgeComputingRunner.Skew skew : SKEWS) {
                    for (long seed : SEEDS) {
                        EdgeComputingRunner.TaskPlan plan = EdgeComputingRunner.generateWorkload(
                                numNodes, traceStart, traceEnd, seed, tasksPerNode,
                                EdgeComputingRunner.DEFAULT_DATA_ITEMS,
                                EdgeComputingRunner.DEFAULT_DEADLINE_MS, skew);

                        // P2P and DistQueue have no master dimension — emit once per (load, skew, seed).
                        EdgeComputingStats p2p = EdgeComputingRunner.runPeerToPeer(plan, seed);
                        writeRow(csv, "P2P", load, skew, "N/A", seed, p2p);
                        done++;

                        EdgeComputingStats dq = EdgeComputingRunner.runDistributedQueue(
                                plan, EdgeComputingRunner.DEFAULT_REPLICATION_FACTOR, seed);
                        writeRow(csv, "DistQueue", load, skew, "N/A", seed, dq);
                        done++;

                        EdgeComputingStats apMW = EdgeComputingRunner.runQuorumMasterWorkerStaticAPs(
                                plan, EdgeComputingRunner.DEFAULT_QUORUM_SIZE,
                                EdgeComputingRunner.DEFAULT_AP_CONTACT_INTERVAL_MS,
                                EdgeComputingRunner.DEFAULT_AP_CONTACT_DURATION_MS, seed);
                        writeRow(csv, "QuorumMW+APs", load, skew, "N/A", seed, apMW);
                        done++;

                        EdgeComputingStats v2APs = EdgeComputingRunner.runAdaptiveV2StaticAPs(
                                plan, EdgeComputingRunner.DEFAULT_QUORUM_SIZE,
                                EdgeComputingRunner.DEFAULT_REPLICATION_FACTOR,
                                EdgeComputingRunner.DEFAULT_AP_CONTACT_INTERVAL_MS,
                                EdgeComputingRunner.DEFAULT_AP_CONTACT_DURATION_MS, seed);
                        writeRow(csv, "AdaptiveV2+APs", load, skew, "N/A", seed, v2APs);
                        done++;

                        for (EdgeComputingRunner.MasterPick mp : MASTERS) {
                            EdgeComputingStats mw = EdgeComputingRunner.runMasterWorker(plan, mp, seed);
                            writeRow(csv, "MW", load, skew, mp.name(), seed, mw);
                            done++;

                            EdgeComputingStats qmw = EdgeComputingRunner.runQuorumMasterWorker(
                                    plan, mp, EdgeComputingRunner.DEFAULT_QUORUM_SIZE, seed);
                            writeRow(csv, "QuorumMW", load, skew, mp.name(), seed, qmw);
                            done++;

                            EdgeComputingStats ad = EdgeComputingRunner.runAdaptive(plan, mp, seed);
                            writeRow(csv, "Adaptive", load, skew, mp.name(), seed, ad);
                            done++;

                            EdgeComputingStats v2 = EdgeComputingRunner.runAdaptiveV2(
                                    plan, mp, EdgeComputingRunner.DEFAULT_QUORUM_SIZE,
                                    EdgeComputingRunner.DEFAULT_REPLICATION_FACTOR, seed);
                            writeRow(csv, "AdaptiveV2", load, skew, mp.name(), seed, v2);
                            done++;

                            progress(done, totalRuns, startMs);
                        }
                    }
                }
            }
        }

        System.out.println();
        System.out.println("Sweep complete: " + done + " runs written to " + OUTPUT_PATH);
    }

    private static int countTotalRuns() {
        // P2P + DistQueue: loads * skews * seeds * 2; MW + Adaptive: loads * skews * masters * seeds * 2.
        int noMaster = LOAD_FACTORS.length * SKEWS.length * SEEDS.length * 4;
        int masterBased = LOAD_FACTORS.length * SKEWS.length * MASTERS.length * SEEDS.length * 4;
        return noMaster + masterBased;
    }

    private static void writeRow(PrintWriter csv, String arch, double load,
                                 EdgeComputingRunner.Skew skew, String master, long seed,
                                 EdgeComputingStats s) {
        csv.printf("%s,%.1f,%s,%s,%d,%d,%d,%d,%.4f,%.4f,%.4f,%.4f,%.2f,%.4f,%.2f%n",
                arch, load, skew.name(), master, seed,
                s.tasksGenerated, s.tasksCompleted, s.tasksExpired,
                s.getCompletionRate(), s.getExpirationRate(), s.getOffloadingRate(),
                s.getDataLocalityRate(), s.getAverageLatency(),
                s.getLoadBalanceStdDev(), s.totalDataTransferredMB);
        csv.flush();
    }

    private static void progress(int done, int total, long startMs) {
        long elapsed = System.currentTimeMillis() - startMs;
        long eta = total > 0 ? (long) ((double) elapsed / done * (total - done)) : 0;
        System.out.printf("  [%d/%d] elapsed=%.1fs eta=%.1fs%n",
                done, total, elapsed / 1000.0, eta / 1000.0);
    }
}
