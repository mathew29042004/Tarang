package io.tarang.stream;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.core.fs.FileStatus;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.plugin.PluginUtils;

/**
 * Prints the newest complete retained checkpoint under a checkpoint root (one directory per job
 * id, then chk-N/_metadata), or nothing. Run by deploy/flink/start-job.sh before the JobManager
 * starts, so a restarted container resumes from its state instead of starting empty.
 *
 * <p>Why: the job runs in application mode without high availability, and a JobManager that
 * restarts (a crash, a host reboot, `docker compose up` after a stop) submits the job afresh.
 * Before this, every such restart dropped all keyed state: de-duplication windows, meter
 * registers and community station health (docs/INCIDENTS.md #17).
 *
 * <p>"Complete" means _metadata exists: Flink writes it last, so a checkpoint interrupted by the
 * stop is never chosen. The newest is decided by _metadata's modification time across all job
 * directories, because each fresh submission gets a new job id.
 */
public final class LatestCheckpoint {
    public static void main(String[] args) throws Exception {
        String root = args.length > 0 ? args[0] : "s3://tarang-lake/checkpoints";
        long maxAgeMs = (args.length > 1 ? Long.parseLong(args[1]) : 168) * 3_600_000L;
        Configuration conf = GlobalConfiguration.loadConfiguration(
                System.getenv().getOrDefault("FLINK_CONF_DIR", "/opt/flink/conf"));
        FileSystem.initialize(conf, PluginUtils.createPluginManagerFromRootFolder(conf));
        Path rootPath = new Path(root);
        FileSystem fs = rootPath.getFileSystem();
        if (!fs.exists(rootPath)) return;
        String best = null;
        long bestTime = System.currentTimeMillis() - maxAgeMs;
        for (FileStatus job : fs.listStatus(rootPath)) {
            if (!job.isDir()) continue;
            FileStatus[] chks = fs.listStatus(job.getPath());
            if (chks == null) continue;
            for (FileStatus chk : chks) {
                if (!chk.isDir() || !chk.getPath().getName().startsWith("chk-")) continue;
                Path meta = new Path(chk.getPath(), "_metadata");
                if (!fs.exists(meta)) continue;
                long t = fs.getFileStatus(meta).getModificationTime();
                if (t > bestTime) {
                    bestTime = t;
                    best = chk.getPath().toString();
                }
            }
        }
        if (best != null) System.out.println(best);
    }
}
