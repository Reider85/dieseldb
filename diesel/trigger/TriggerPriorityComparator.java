package diesel.trigger;

import java.util.Comparator;

/** Orders AFTER triggers by priority; stable sort keeps creation order for ties (prompt4 #98). */
public final class TriggerPriorityComparator implements Comparator<Trigger> {
    public static final TriggerPriorityComparator INSTANCE = new TriggerPriorityComparator();

    @Override
    public int compare(Trigger first, Trigger second) {
        return Integer.compare(first.getPriority(), second.getPriority());
    }
}
