package diesel.types;

import diesel.storage.json.JsonEvent;
import diesel.storage.json.JsonParserConfig;
import diesel.storage.json.JsonStreamGenerator;
import diesel.storage.json.JsonStreamParser;
import diesel.storage.json.JsonStreams;

import java.io.IOException;
import java.io.Serializable;
import java.io.StringReader;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public final class JsonbValue implements Serializable {
    private static final long serialVersionUID = 1L;

    private enum NodeKind { OBJECT, ARRAY, STRING, NUMBER, BOOLEAN, NULL }

    private static final class Node implements Serializable {
        private static final long serialVersionUID = 1L;
        final NodeKind kind;
        final LinkedHashMap<String, Node> object = new LinkedHashMap<>();
        private final List<Node> array = new ArrayList<>();
        String text;

        Node(NodeKind kind) {
            this.kind = kind;
        }

        Node copy() {
            Node result = new Node(kind);
            result.text = text;
            for (Map.Entry<String, Node> entry : object.entrySet()) {
                result.object.put(entry.getKey(), entry.getValue().copy());
            }
            for (Node child : array) {
                result.array.add(child.copy());
            }
            return result;
        }
    }

    private final Node root;
    private final String canonical;
    private final Map<String, String> scalarByPath;
    private final Set<String> keyPaths;

    private JsonbValue(Node root) {
        this.root = root;
        this.canonical = render(root);
        Map<String, String> values = new LinkedHashMap<>();
        Set<String> keys = new LinkedHashSet<>();
        index(root, List.of(), values, keys);
        this.scalarByPath = Map.copyOf(values);
        this.keyPaths = Set.copyOf(keys);
    }

    public static JsonbValue parse(String text) {
        if (text == null) {
            throw new IllegalArgumentException("JSONB value must not be null");
        }
        try (JsonStreamParser parser = JsonStreams.createParser(new StringReader(text), JsonParserConfig.defaults())) {
            return new JsonbValue(readAfter(parser, parser.nextToken()));
        } catch (Exception e) {
            throw new IllegalArgumentException("Invalid JSONB value: " + text, e);
        }
    }

    public static JsonbValue ofLiteral(String literal) {
        try {
            return parse(literal);
        } catch (IllegalArgumentException e) {
            Node node = new Node(NodeKind.STRING);
            node.text = literal;
            return new JsonbValue(node);
        }
    }

    private static Node readAfter(JsonStreamParser parser, JsonEvent event) throws IOException {
        if (event == JsonEvent.START_OBJECT) {
            return readObject(parser);
        }
        if (event == JsonEvent.START_ARRAY) {
            return readArray(parser);
        }
        return switch (event) {
            case VALUE_STRING -> scalar(NodeKind.STRING, parser.getText());
            case VALUE_NUMBER_INT, VALUE_NUMBER_FLOAT -> scalar(NodeKind.NUMBER, parser.getText());
            case VALUE_TRUE -> scalar(NodeKind.BOOLEAN, "true");
            case VALUE_FALSE -> scalar(NodeKind.BOOLEAN, "false");
            case VALUE_NULL -> new Node(NodeKind.NULL);
            default -> throw new IOException("Unexpected JSON event: " + event);
        };
    }

    private static Node readObject(JsonStreamParser parser) throws IOException {
        Node node = new Node(NodeKind.OBJECT);
        while (true) {
            JsonEvent next = parser.nextToken();
            if (next == JsonEvent.END_OBJECT) {
                break;
            }
            if (next == JsonEvent.FIELD_NAME) {
                node.object.put(parser.currentName(), read(parser));
            }
        }
        return node;
    }

    private static Node readArray(JsonStreamParser parser) throws IOException {
        Node node = new Node(NodeKind.ARRAY);
        while (true) {
            JsonEvent next = parser.nextToken();
            if (next == JsonEvent.END_ARRAY) {
                break;
            }
            node.array.add(readAfter(parser, next));
        }
        return node;
    }

    private static Node read(JsonStreamParser parser) throws IOException {
        return readAfter(parser, parser.nextToken());
    }

    private static Node scalar(NodeKind kind, String text) {
        Node node = new Node(kind);
        node.text = text;
        return node;
    }

    private static boolean isScalar(Node node) {
        return node.kind != NodeKind.OBJECT && node.kind != NodeKind.ARRAY;
    }

    private static List<String> append(List<String> path, String segment) {
        List<String> result = new ArrayList<>(path);
        result.add(segment);
        return result;
    }

    private static void index(Node node, List<String> path, Map<String, String> values, Set<String> keys) {
        if (node.kind == NodeKind.OBJECT) {
            for (Map.Entry<String, Node> entry : node.object.entrySet()) {
                List<String> child = append(path, entry.getKey());
                String joined = String.join(".", child);
                keys.add(joined);
                Node value = entry.getValue();
                if (isScalar(value)) {
                    values.put(joined, render(value));
                } else {
                    index(value, child, values, keys);
                }
            }
        } else if (node.kind == NodeKind.ARRAY) {
            for (int i = 0; i < node.array.size(); i++) {
                List<String> child = append(path, Integer.toString(i));
                Node value = node.array.get(i);
                if (isScalar(value)) {
                    values.put(String.join(".", child), render(value));
                } else {
                    index(value, child, values, keys);
                }
            }
        }
    }

    private static String render(Node node) {
        StringWriter out = new StringWriter();
        try (JsonStreamGenerator generator = JsonStreams.createGenerator(out, JsonParserConfig.defaults())) {
            write(generator, node);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot render JSONB value", e);
        }
        return out.toString();
    }

    private static void write(JsonStreamGenerator generator, Node node) throws IOException {
        switch (node.kind) {
            case OBJECT -> {
                generator.writeStartObject();
                for (Map.Entry<String, Node> entry : node.object.entrySet()) {
                    generator.writeFieldName(entry.getKey());
                    write(generator, entry.getValue());
                }
                generator.writeEndObject();
            }
            case ARRAY -> {
                generator.writeStartArray();
                for (Node child : node.array) {
                    write(generator, child);
                }
                generator.writeEndArray();
            }
            case STRING -> generator.writeString(node.text);
            case NUMBER -> generator.writeNumber(new BigDecimal(node.text));
            case BOOLEAN -> generator.writeBoolean(Boolean.parseBoolean(node.text));
            case NULL -> generator.writeNull();
        }
    }

    public String text() {
        return canonical;
    }

    public Map<String, String> scalarByPath() {
        return scalarByPath;
    }

    public Set<String> keyPaths() {
        return keyPaths;
    }

    public Set<String> terms() {
        Set<String> terms = new LinkedHashSet<>(keyPaths);
        for (Map.Entry<String, String> entry : scalarByPath.entrySet()) {
            terms.add(entry.getKey() + "=" + entry.getValue());
        }
        return terms;
    }

    public String extract(List<String> path) {
        return scalarByPath.get(String.join(".", path));
    }

    public String extractText(List<String> path) {
        String raw = extract(path);
        if (raw == null || !raw.startsWith("\"")) {
            return raw;
        }
        try (JsonStreamParser parser = JsonStreams.createParser(new StringReader(raw), JsonParserConfig.defaults())) {
            JsonEvent event = parser.nextToken();
            return event == JsonEvent.VALUE_STRING ? parser.getText() : raw;
        } catch (Exception e) {
            return raw;
        }
    }

    public boolean hasKey(List<String> path) {
        String joined = String.join(".", path);
        return keyPaths.contains(joined) || scalarByPath.containsKey(joined);
    }

    public boolean contains(JsonbValue other) {
        if (other.keyPaths.isEmpty() && other.scalarByPath.isEmpty()) {
            return !isScalar(other.root) && Objects.equals(canonical, other.canonical);
        }
        for (Map.Entry<String, String> entry : other.scalarByPath.entrySet()) {
            if (!Objects.equals(entry.getValue(), scalarByPath.get(entry.getKey()))) {
                return false;
            }
        }
        for (String path : other.keyPaths) {
            if (!keyPaths.contains(path) && !scalarByPath.containsKey(path)) {
                return false;
            }
        }
        return true;
    }

    public JsonbValue set(List<String> path, JsonbValue newValue) {
        if (path == null || path.isEmpty()) {
            return newValue;
        }
        Node current = root.copy();
        Node cursor = current;
        for (int i = 0; i < path.size(); i++) {
            String segment = path.get(i);
            boolean last = i == path.size() - 1;
            if (cursor.kind == NodeKind.OBJECT) {
                cursor = setInObject(cursor, path, i, segment, last, newValue);
            } else if (cursor.kind == NodeKind.ARRAY) {
                cursor = setInArray(cursor, path, i, segment, last, newValue);
            } else {
                throw new IllegalArgumentException("JSONB path does not resolve to a container: " + segment);
            }
        }
        return new JsonbValue(current);
    }

    private static Node containerForNext(List<String> path, int index) {
        boolean numeric = index + 1 < path.size() && path.get(index + 1).chars().allMatch(Character::isDigit);
        return new Node(numeric ? NodeKind.ARRAY : NodeKind.OBJECT);
    }

    private static Node setInObject(Node cursor, List<String> path, int index,
                                    String segment, boolean last, JsonbValue newValue) {
        if (last) {
            cursor.object.put(segment, newValue.root.copy());
            return cursor;
        }
        Node next = cursor.object.get(segment);
        if (next == null || isScalar(next)) {
            next = containerForNext(path, index);
            cursor.object.put(segment, next);
        }
        return next;
    }

    private static Node setInArray(Node cursor, List<String> path, int index,
                                   String segment, boolean last, JsonbValue newValue) {
        int position = parseArrayIndex(segment);
        while (cursor.array.size() <= position) {
            cursor.array.add(new Node(NodeKind.NULL));
        }
        if (last) {
            cursor.array.set(position, newValue.root.copy());
            return cursor;
        }
        Node next = cursor.array.get(position);
        if (isScalar(next)) {
            next = containerForNext(path, index);
            cursor.array.set(position, next);
        }
        return next;
    }

    private static int parseArrayIndex(String segment) {
        int index;
        try {
            index = Integer.parseInt(segment);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("JSONB array index expected: " + segment, e);
        }
        if (index < 0) {
            throw new IllegalArgumentException("JSONB array index out of bounds: " + segment);
        }
        return index;
    }

    @Override
    public String toString() {
        return canonical;
    }
}
