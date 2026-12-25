package diesel.backup;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Command-line interface for diesel_backup tool.
 * Creates physical backups of DieselDB databases.
 */
public class DieselBackup {
    
    private static final String VERSION = "1.0.0";
    
    public static void main(String[] args) {
        if (args.length == 0) {
            printUsage();
            System.exit(1);
        }
        
        try {
            if (args[0].equals("--help") || args[0].equals("-h")) {
                printUsage();
                System.exit(0);
            } else if (args[0].equals("--version")) {
                out("diesel_backup " + VERSION);
                System.exit(0);
            } else if (args[0].equals("backup")) {
                handleBackupCommand(args);
            } else {
                err("Unknown command: " + args[0]);
                printUsage();
                System.exit(1);
            }
        } catch (Exception e) {
            err("Error: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }
    
    private static void handleBackupCommand(String[] args) throws IOException {
        if (args.length < 3) {
            err("Usage: diesel_backup backup <database-dir> <backup-dir>");
            System.exit(1);
        }
        
        String databaseDirPath = args[1];
        String backupDirPath = args[2];
        
        Path databaseDir = Paths.get(databaseDirPath);
        Path backupDir = Paths.get(backupDirPath);
        
        // Validate database directory
        if (!databaseDir.toFile().exists()) {
            err("Error: Database directory does not exist: " + databaseDirPath);
            System.exit(1);
        }
        
        if (!databaseDir.toFile().isDirectory()) {
            err("Error: Database path is not a directory: " + databaseDirPath);
            System.exit(1);
        }
        
        // Check if backup directory already exists
        if (backupDir.toFile().exists()) {
            if (!backupDir.toFile().isDirectory()) {
                err("Error: Backup path exists but is not a directory: " + backupDirPath);
                System.exit(1);
            }
            
            if (backupDir.toFile().list().length > 0) {
                err("Error: Backup directory is not empty: " + backupDirPath);
                err("Use a different directory or empty it first.");
                System.exit(1);
            }
        }
        
        out("DieselDB Physical Backup Tool");
        out("==============================");
        out("Database: " + databaseDirPath);
        out("Backup: " + backupDirPath);
        out();
        
        try {
            // Create physical backup
            PhysicalBackup backup = new PhysicalBackup(databaseDir, backupDir);
            backup.backup();
            
            out();
            out("Backup completed successfully!");
            
        } catch (Exception e) {
            err("Backup failed: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }
    
    private static void printUsage() {
        out("DieselDB Physical Backup Tool v" + VERSION);
        out();
        out("Usage:");
        out("  diesel_backup backup <database-dir> <backup-dir>");
        out("  diesel_backup --help");
        out("  diesel_backup --version");
        out();
        out("Commands:");
        out("  backup    Create a physical backup of the database");
        out("  --help    Show this help message");
        out("  --version Show version information");
        out();
        out("Examples:");
        out("  diesel_backup backup /path/to/database /path/to/backup");
        out();
        out("Environment Variables:");
        out("  DIESEL_HOME    Path to DieselDB installation directory");
        out();
        out("The backup creates a consistent snapshot by:");
        out("1. Triggering a checkpoint to create a consistent snapshot");
        out("2. Copying all data pages (frozen snapshot)");
        out("3. Copying WAL segments from checkpoint to current");
        out("4. Creating a backup manifest with checksums");
    }

    private static void out() {
        writeCli(false, "");
    }

    private static void out(Object message) {
        writeCli(false, message);
    }

    private static void err(Object message) {
        writeCli(true, message);
    }

    /**
     * Sole stdout/stderr channel of this CLI tool: usage text and status
     * messages are the tool's public contract, not application logging.
     * Direct writes are confined to this method, so java:S106 is suppressed
     * here only.
     */
    @SuppressWarnings("java:S106")
    private static void writeCli(boolean error, Object message) {
        PrintStream stream = error ? System.err : System.out;
        stream.println(message);
    }
}
