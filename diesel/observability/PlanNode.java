package diesel.observability;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class PlanNode {

    private static final Pattern CARDINALITY = Pattern.compile(
            "(?i)\\b(?:estimated rows|rows)\\s*[:=]\\s*([0-9]+)");
    private static final Pattern PARALLEL_COST = Pattern.compile(
            "(?i)parallel cost\\s*[:=]\\s*([0-9]+(?:\\.[0-9]+)?)");
    private static final Pattern SEQUENTIAL_COST = Pattern.compile(
            "(?i)sequential cost\\s*[:=]\\s*([0-9]+(?:\\.[0-9]+)?)");
    private static final Pattern COST_BREAKDOWN = Pattern.compile(
            "(?i)cost breakdown:\\s*([0-9]+(?:\\.[0-9]+)?)");

    private final String type;
    private final String label;
    private final Long estimatedRows;
    private final Double cost;
    private final List<PlanNode> children = new ArrayList<>();

    private PlanNode(String type, String label, Long estimatedRows, Double cost) {
        this.type = type;
        this.label = label;
        this.estimatedRows = estimatedRows;
        this.cost = cost;
    }

    public static PlanNode parse(String planText) {
        PlanNode root = new PlanNode("ROOT", "Execution Plan", null, null);
        if (planText == null || planText.isBlank()) {
            return root;
        }
        List<PlanNode> stack = new ArrayList<>();
        List<Integer> depths = new ArrayList<>();
        stack.add(root);
        depths.add(0);
        String[] lines = planText.split("\\R");
        for (int i = 0; i < lines.length; i++) {
            String line = lines[i].stripTrailing();
            if (line.isBlank()) {
                continue;
            }
            if (i == 0 && "Execution Plan".equals(line.strip())) {
                continue;
            }
            int indent = line.length() - line.stripLeading().length();
            int depth = Math.min(2, indent / 2);
            String label = line.strip();
            while (stack.size() > 1 && depths.get(depths.size() - 1) >= depth) {
                stack.remove(stack.size() - 1);
                depths.remove(depths.size() - 1);
            }
            PlanNode parent = stack.get(stack.size() - 1);
            PlanNode node = new PlanNode(typeOf(label), label, cardinalityOf(label), costOf(label));
            parent.children.add(node);
            if (depth > 0) {
                stack.add(node);
                depths.add(depth);
            }
        }
        return root;
    }

    public JsonObject toJson() {
        JsonObject body = new JsonObject();
        body.addProperty("type", type);
        body.addProperty("label", label);
        if (estimatedRows != null) {
            body.addProperty("cardinality", estimatedRows);
        }
        if (cost != null) {
            body.addProperty("cost", cost);
        }
        JsonArray childrenJson = new JsonArray();
        for (PlanNode child : children) {
            childrenJson.add(child.toJson());
        }
        body.add("children", childrenJson);
        return body;
    }

    public int nodeCount() {
        int count = 1;
        for (PlanNode child : children) {
            count += child.nodeCount();
        }
        return count;
    }

    private static String typeOf(String label) {
        int end = 0;
        while (end < label.length() && Character.isLetterOrDigit(label.charAt(end))) {
            end++;
        }
        return end == 0 ? "NODE" : label.substring(0, end).toUpperCase(Locale.ROOT);
    }

    private static Long cardinalityOf(String label) {
        Matcher matcher = CARDINALITY.matcher(label);
        return matcher.find() ? Long.valueOf(matcher.group(1)) : null;
    }

    private static Double costOf(String label) {
        Double cost = first(PARALLEL_COST, label);
        if (cost == null) {
            cost = first(SEQUENTIAL_COST, label);
        }
        if (cost == null) {
            cost = first(COST_BREAKDOWN, label);
        }
        return cost;
    }

    private static Double first(Pattern pattern, String label) {
        Matcher matcher = pattern.matcher(label);
        return matcher.find() ? Double.valueOf(matcher.group(1)) : null;
    }
}
