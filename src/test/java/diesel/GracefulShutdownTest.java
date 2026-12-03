package diesel;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

// @Isolated (TESTS-7): spawns a server SUBPROCESS and waits only 15s for it to
// become ready (Awaitility) - that wait starves when 4+ other classes compete
// for CPU (observed ConditionTimeout under the merged '-P all' run). Native
// home was the network profile: one class per fork, quiet machine.
@Tag("network")
@Isolated
public class GracefulShutdownTest {
    private static final Logger LOGGER = Logger.getLogger(GracefulShutdownTest.class.getName());

    // Server subprocess runs with cwd = this temp dir, so it never touches the
    // REPO's shared data/ directory (prompt70 uses the same pattern). In the
    // merged '-P all' run other tests actively write repo data/, and a
    // subprocess inheriting that cwd blocked > 15s on startup (ConditionTimeout
    // at waitForServerReady) - the fresh dir removes the shared-file coupling.
    @TempDir
    Path serverWorkDir;

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void serverTerminatesCleanlyOnSigterm() throws Exception {
        boolean isWindows = System.getProperty("os.name", "").toLowerCase().contains("win");
        int port = freePort();
        String javaBin = System.getProperty("java.home") + File.separator + "bin" + File.separator
                + (isWindows ? "java.exe" : "java");
        String classpath = System.getProperty("java.class.path");

        ProcessBuilder pb = new ProcessBuilder(javaBin, "-cp", classpath, "diesel.DatabaseServer", String.valueOf(port));
        pb.redirectErrorStream(true);
        pb.directory(serverWorkDir.toFile());
        Process process = pb.start();

        List<String> outputLines = new ArrayList<>();
        Thread outputPump = new Thread(() -> {
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream()))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    synchronized (outputLines) {
                        outputLines.add(line);
                    }
                }
            } catch (IOException ignored) {
                // Process stream closed while the server is shutting down
            }
        }, "graceful-shutdown-output-pump");
        outputPump.setDaemon(true);
        outputPump.start();

        try {
            waitForServerReady(port, outputLines);
            LOGGER.log(Level.INFO, "Server process started on port {0}, opening a client connection", port);

            try (Socket client = new Socket("localhost", port)) {
                LOGGER.log(Level.INFO, "Client connected, sending SIGTERM via process.destroy()");
                process.destroy();

                assertTrue(process.waitFor(30, TimeUnit.SECONDS),
                        "Server process should terminate within 30 seconds after SIGTERM");

                if (isWindows) {
                    LOGGER.log(Level.INFO, "Windows: Process.destroy() is forceful and does not run JVM shutdown hooks; only termination is verified");
                } else {
                    assertEquals(0, process.exitValue(), "Server should exit with status 0 after graceful shutdown");
                }
            }
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(10, TimeUnit.SECONDS);
            }
        }
        outputPump.join(5000);

        // Exit status 0 is the graceful-shutdown contract: the JVM's default
        // SIGTERM disposition yields 128+15=143, so 0 proves DatabaseServer's
        // TERM handler performed the stop. We deliberately do NOT assert on the
        // "Database server stopped" console line: when the child's stdout is a
        // pipe (ProcessBuilder), Logback's console appender can lose the
        // handler-thread records during shutdown even though the data is
        // flushed (independently reproduced on Linux). The line remains in the
        // rolled log file and in a file-redirected run, just not reliably in
        // the piped capture.
    }

    private int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private void waitForServerReady(int port, List<String> outputLines) {
        TestWaitHelper.waitForCondition(() -> {
            try (Socket s = new Socket("localhost", port)) {
                return true;
            } catch (IOException e) {
                return false;
            }
        }, Duration.ofSeconds(15));
    }
}
