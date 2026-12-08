package diesel.tx;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Append-only durable state machine for distributed transactions. Every state
 * transition is written to disk before the coordinator sends the next message
 * to participants, so a restarted coordinator can replay incomplete decisions.
 */
public final class CoordinatorLog {
    private final Path path;
    private final Map<String, Entry> entries = new LinkedHashMap<>();
    private FileChannel channel;

    private record Entry(String gid, CoordinatorState state, List<String> participants,
                         HeuristicDecision heuristic) {
    }

    public CoordinatorLog(Path path) {
        this.path = path;
        load();
    }

    public synchronized void begin(String gid, List<String> participants) {
        append(new Entry(gid, CoordinatorState.PREPARING, List.copyOf(participants), HeuristicDecision.NONE));
    }

    public synchronized void state(String gid, CoordinatorState state) {
        Entry current = entries.get(gid);
        if (current == null) {
            throw new IllegalArgumentException("Unknown 2PC transaction: " + gid);
        }
        append(new Entry(gid, state, current.participants(), current.heuristic()));
    }

    public synchronized void heuristic(String gid, HeuristicDecision decision) {
        Entry current = entries.get(gid);
        if (current == null) {
            throw new IllegalArgumentException("Unknown 2PC transaction: " + gid);
        }
        append(new Entry(gid, CoordinatorState.HEURISTIC, current.participants(), decision));
    }

    public synchronized List<String> incomplete() {
        List<String> result = new ArrayList<>();
        for (Entry entry : entries.values()) {
            if (entry.state() != CoordinatorState.COMMITTED && entry.state() != CoordinatorState.ABORTED
                    && entry.state() != CoordinatorState.HEURISTIC) {
                result.add(entry.gid());
            }
        }
        return result;
    }

    public synchronized CoordinatorState stateOf(String gid) {
        Entry entry = entries.get(gid);
        return entry == null ? null : entry.state();
    }

    public synchronized List<String> participants(String gid) {
        Entry entry = entries.get(gid);
        return entry == null ? List.of() : entry.participants();
    }

    public synchronized HeuristicDecision decisionOf(String gid) {
        Entry entry = entries.get(gid);
        return entry == null ? HeuristicDecision.NONE : entry.heuristic();
    }

    public synchronized void close() {
        if (channel == null) {
            return;
        }
        try {
            channel.close();
        } catch (IOException e) {
            throw new IllegalStateException("Cannot close 2PC coordinator log: " + e.getMessage(), e);
        } finally {
            channel = null;
        }
    }

    private void append(Entry entry) {
        String line = String.join("|", entry.gid(), entry.state().name(),
                String.join(",", entry.participants()), entry.heuristic().name()) + "\n";
        try {
            FileChannel openChannel = channel();
            openChannel.write(ByteBuffer.wrap(line.getBytes(StandardCharsets.UTF_8)));
            openChannel.force(true);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot persist 2PC coordinator state: " + e.getMessage(), e);
        }
        entries.put(entry.gid(), entry);
    }

    private FileChannel channel() throws IOException {
        if (channel == null) {
            if (path.getParent() != null) {
                Files.createDirectories(path.getParent());
            }
            channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.APPEND);
        }
        return channel;
    }

    private void load() {
        if (!Files.exists(path)) {
            return;
        }
        try {
            for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
                if (line.isBlank()) {
                    continue;
                }
                String[] parts = line.split("\\|", -1);
                if (parts.length < 4) {
                    continue;
                }
                List<String> participants = parts[2].isBlank() ? List.of() : List.of(parts[2].split(","));
                CoordinatorState state;
                HeuristicDecision decision;
                try {
                    state = CoordinatorState.valueOf(parts[1]);
                    decision = HeuristicDecision.valueOf(parts[3]);
                } catch (IllegalArgumentException e) {
                    continue;
                }
                entries.put(parts[0], new Entry(parts[0], state, participants, decision));
            }
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read 2PC coordinator log: " + e.getMessage(), e);
        }
    }
}
