package diesel.backup;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * In-flight state of the backup started from the admin UI (prompt4 #144).
 *
 * <p>The backup runs on a daemon thread and publishes its stage messages so
 * the UI can poll progress while {@link PhysicalBackup} copies files.
 */
public final class BackupJob {

    public enum Status {
        IDLE,
        RUNNING,
        SUCCESS,
        FAILED
    }

    private final Path databaseDir;
    private final List<String> steps = Collections.synchronizedList(new ArrayList<>());

    private volatile Status status = Status.IDLE;
    private volatile String progress = "";
    private volatile String error;
    private volatile Path targetDir;
    private volatile Instant startedAt;
    private volatile Instant finishedAt;
    private Thread worker;

    public BackupJob(String databaseDir) {
        this.databaseDir = Paths.get(databaseDir == null || databaseDir.isBlank() ? "." : databaseDir);
    }

    /** Starts a backup unless one is already running. */
    public synchronized boolean start(String backupDir) {
        if (status == Status.RUNNING) {
            return false;
        }
        steps.clear();
        error = null;
        progress = "";
        finishedAt = null;
        targetDir = Paths.get(backupDir == null || backupDir.isBlank() ? "data/backups" : backupDir);
        startedAt = Instant.now();
        status = Status.RUNNING;
        worker = new Thread(this::run, "diesel-admin-backup");
        worker.setDaemon(true);
        worker.start();
        return true;
    }

    private void run() {
        try {
            new PhysicalBackup(databaseDir, targetDir).backup(this::recordStep);
            status = Status.SUCCESS;
            progress = "Backup completed successfully!";
        } catch (Exception e) {
            error = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            progress = "Backup failed";
            status = Status.FAILED;
        } finally {
            finishedAt = Instant.now();
        }
    }

    private void recordStep(String step) {
        steps.add(step);
        progress = step;
    }

    public Status status() {
        return status;
    }

    public String progress() {
        return progress;
    }

    public String error() {
        return error;
    }

    public String backupDir() {
        return targetDir == null ? null : targetDir.toString();
    }

    public Instant startedAt() {
        return startedAt;
    }

    public Instant finishedAt() {
        return finishedAt;
    }

    public List<String> steps() {
        synchronized (steps) {
            return List.copyOf(steps);
        }
    }
}
