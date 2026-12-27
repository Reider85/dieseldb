package diesel.backup;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Command-line interface for diesel_restore tool.
 * Restores DieselDB databases from physical backups.
 */
public class DieselRestore {
    
    private static final String VERSION = "1.0.0";
    
    /**
     * Runs the CLI and returns an exit code. Split from {@link #main} so tests
     * can exercise argument parsing without {@code System.exit} killing the JVM.
     */
    public static int run(String[] args) {
        if (args.length == 0) {
            printUsage();
            return 1;
        }

        try {
            if (args[0].equals("--help") || args[0].equals("-h")) {
                printUsage();
                return 0;
            }
            if (args[0].equals("--version")) {
                out("diesel_restore " + VERSION);
                return 0;
            }
            if (args[0].equals("restore")) {
                return handleRestoreCommand(args);
            }
            err("Unknown command: " + args[0]);
            printUsage();
            return 1;
        } catch (Exception e) {
            err("Error: " + e.getMessage());
            e.printStackTrace();
            return 1;
        }
    }

    public static void main(String[] args) {
        System.exit(run(args));
    }

    private static int handleRestoreCommand(String[] args) throws IOException {
        if (args.length < 3) {
            err("Usage: diesel_restore restore <backup-dir> <target-dir> "
                    + "[--pitr <timestamp>] [--wal-dir <dir>] [--yes]");
            return 1;
        }

        String backupDirPath = args[1];
        String targetDirPath = args[2];
        RestoreOptions options = new RestoreOptions();
        int i = 3;
        while (i < args.length) {
            int next = parseRestoreOption(args, i, options);
            if (next < 0) {
                return 1;
            }
            i = next;
            i++;
        }

        Path backupDir = Paths.get(backupDirPath);
        Path targetDir = Paths.get(targetDirPath);

        // Validate backup directory
        if (!PhysicalRestore.validateBackupDirectory(backupDir)) {
            err("Error: Invalid backup directory: " + backupDirPath);
            err("The backup directory must contain:");
            err("  - backup_manifest.json");
            err("  - Data files (.table, .csv, etc.)");
            err("  - WAL files (.log)");
            return 1;
        }

        // Check if target directory is safe
        PhysicalRestore restore = new PhysicalRestore(backupDir, targetDir);
        if (!restore.isTargetSafe()) {
            err("Error: Target directory is not empty: " + targetDirPath);
            err("Restore requires an empty target directory.");
            err("Use a different directory or empty it first.");
            return 1;
        }

        printRestoreHeader(backupDirPath, targetDirPath, options.pitrTimestamp);
        restore.displayBackupInfo();
        out();

        // Confirm restore (skipped with --yes for non-interactive PITR runs)
        if (!options.assumeYes && !confirmRestore()) {
            return 0;
        }
        return executeRestore(restore, backupDir, targetDir, targetDirPath, options);
    }

    private static final class RestoreOptions {
        String pitrTimestamp;
        String walDirPath;
        boolean assumeYes;
    }

    /** Parses the option at {@code index}, returning the last consumed index or -1 on error. */
    private static int parseRestoreOption(String[] args, int index, RestoreOptions options) {
        String arg = args[index];
        if ("--yes".equals(arg)) {
            options.assumeYes = true;
            return index;
        }
        if ("--pitr".equals(arg) || "--wal-dir".equals(arg)) {
            if (index + 1 >= args.length) {
                err("Error: " + arg + " requires a "
                        + ("--pitr".equals(arg) ? "timestamp" : "directory") + " argument");
                return -1;
            }
            if ("--pitr".equals(arg)) {
                options.pitrTimestamp = args[++index];
            } else {
                options.walDirPath = args[++index];
            }
            return index;
        }
        err("Unknown restore option: " + arg);
        printUsage();
        return -1;
    }

    private static void printRestoreHeader(String backupDirPath, String targetDirPath, String pitrTimestamp) {
        out("DieselDB Physical Restore Tool");
        out("===============================");
        out("Backup: " + backupDirPath);
        out("Target: " + targetDirPath);
        if (pitrTimestamp != null) {
            out("PITR target: " + pitrTimestamp);
        }
        out();
    }

    private static boolean confirmRestore() {
        prompt("Proceed with restore? (yes/no): ");
        java.util.Scanner scanner = new java.util.Scanner(System.in);
        String response = scanner.nextLine().trim().toLowerCase();
        scanner.close();
        if (!response.equals("yes") && !response.equals("y")) {
            out("Restore cancelled.");
            return false;
        }
        return true;
    }

    private static int executeRestore(PhysicalRestore restore, Path backupDir, Path targetDir,
                                      String targetDirPath, RestoreOptions options) {
        try {
            if (options.pitrTimestamp != null) {
                // Point-in-time restore: chain-restore, then replay the staged
                // WAL up to the requested timestamp (prompt 4 #43).
                long targetMs = PitrManager.parseTimestamp(options.pitrTimestamp);
                Path walDir = options.walDirPath != null
                        ? Paths.get(options.walDirPath)
                        : backupDir;
                diesel.recovery.PitrResult result = PitrManager.recoverToTimestamp(
                        backupDir, java.util.List.of(), walDir, targetDir, targetMs);
                out();
                out("Point-in-time restore completed successfully!");
                out(result);
            } else {
                // Perform restore
                restore.restore();

                out();
                out("Restore completed successfully!");
            }

            out();
            out("Next steps:");
            out("1. Start the DieselDB server with the restored database:");
            out("   diesel_server " + targetDirPath);
            out("2. Verify the database integrity:");
            out("   diesel_cli --database " + targetDirPath + " \"SELECT COUNT(*) FROM information_schema.tables\"");
        } catch (Exception e) {
            err("Restore failed: " + e.getMessage());
            e.printStackTrace();
            return 1;
        }
        return 0;
    }
    
    private static void printUsage() {
        out("DieselDB Physical Restore Tool v" + VERSION);
        out();
        out("Usage:");
        out("  diesel_restore restore <backup-dir> <target-dir> [--pitr <timestamp>] [--wal-dir <dir>] [--yes]");
        out("  diesel_restore --help");
        out("  diesel_restore --version");
        out();
        out("Commands:");
        out("  restore     Restore a database from a physical backup");
        out("  --help      Show this help message");
        out("  --version   Show version information");
        out();
        out("Restore options:");
        out("  --pitr <timestamp>  Point-in-time restore (prompt4 #43): replay the WAL up to");
        out("                       <timestamp> (yyyy-MM-dd HH:mm:ss). Requires a valid WAL");
        out("                       directory (defaults to the backup dir, override with --wal-dir).");
        out("  --wal-dir <dir>     Directory holding the WAL segments to replay for --pitr.");
        out("  --yes               Skip the interactive confirmation (for scripted PITR runs).");
        out();
        out("Examples:");
        out("  diesel_restore restore /path/to/backup /path/to/restored_database");
        out("  diesel_restore restore /path/to/backup /path/to/restored \\");
        out("      --pitr '2026-10-05 14:30:00' --wal-dir /path/to/wal --yes");
        out();
        out("Environment Variables:");
        out("  DIESEL_HOME    Path to DieselDB installation directory");
        out();
        out("The restore process:");
        out("1. Copies all backup files to the target directory");
        out("2. Replays WAL segments to bring database to consistent state");
        out("3. Validates the restored database integrity");
        out();
        out("Important:");
        out("- The target directory must be empty");
        out("- The backup directory must be a valid DieselDB backup");
        out("- This will completely replace any existing database at the target location");
    }

    private static void out() {
        writeCli(false, true, "");
    }

    private static void out(Object message) {
        writeCli(false, true, message);
    }

    private static void err(Object message) {
        writeCli(true, true, message);
    }

    private static void prompt(Object message) {
        writeCli(false, false, message);
    }

    /**
     * Sole stdout/stderr channel of this CLI tool: usage text, status messages
     * and the interactive confirmation prompt are the tool's public contract,
     * not application logging. Direct writes are confined to this method, so
     * java:S106 is suppressed here only.
     */
    @SuppressWarnings("java:S106")
    private static void writeCli(boolean error, boolean newline, Object message) {
        PrintStream stream = error ? System.err : System.out;
        if (newline) {
            stream.println(message);
        } else {
            stream.print(message);
        }
    }
}
