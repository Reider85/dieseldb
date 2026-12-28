package diesel;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.stream.Collectors;

/**
 * A B-tree secondary index mapping keys to the row indexes that hold them.
 * Supports exact lookup via {@link #search} and ordered range lookups via
 * {@link #rangeSearch}. Null keys are ignored on insert and remove.
 *
 * @see Index
 */
class BTreeIndex implements Index, Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(BTreeIndex.class);
    
    /**
     * Threshold for using parallel index scan (minimum estimated rows to trigger parallel processing).
     * Below this threshold, sequential scan is used to avoid parallelism overhead.
     */
    private static long parallelIndexScanThreshold = 10000;
    
    /**
     * Shared ForkJoinPool for parallel index scan operations.
     * Uses Runtime.getRuntime().availableProcessors() parallelism.
     * Daemon threads so it does not block JVM exit.
     */
    private static final ForkJoinPool INDEX_SCAN_POOL = new ForkJoinPool(
            Runtime.getRuntime().availableProcessors(),
            pool -> {
                ForkJoinWorkerThread t = ForkJoinPool.defaultForkJoinWorkerThreadFactory.newThread(pool);
                t.setDaemon(true);
                t.setName("diesel-index-scan-" + t.getPoolIndex());
                return t;
            },
            null, true);
    
    static {
        loadParallelIndexScanConfig();
    }

    private static class Node implements Serializable {
        private static final long serialVersionUID = 1L;
        transient List<Object> keys;
        transient List<List<Integer>> rowIndices; // For leaf nodes, each key maps to a list of row indices
        transient List<Node> children; // For internal nodes
        boolean isLeaf;

        Node(boolean isLeaf) {
            this.isLeaf = isLeaf;
            this.keys = new ArrayList<>();
            this.rowIndices = isLeaf ? new ArrayList<>() : null;
            this.children = isLeaf ? null : new ArrayList<>();
        }

        private void writeObject(ObjectOutputStream out) throws IOException {
            out.defaultWriteObject();
            out.writeObject(keys);
            out.writeObject(rowIndices);
            out.writeObject(children);
        }

        private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
            in.defaultReadObject();
            keys = (List<Object>) in.readObject();
            rowIndices = (List<List<Integer>>) in.readObject();
            children = (List<Node>) in.readObject();
        }
    }

    private Node root;
    private final int t; // Minimum degree (defines the range for number of keys)
    private final Class<?> keyType;

    /**
     * Creates an empty B-tree index for the given key type.
     *
     * @param keyType the Java type of the indexed keys
     */
    public BTreeIndex(Class<?> keyType) {
        this.t = 3; // Minimum degree, can be adjusted
        this.root = new Node(true);
        this.keyType = keyType;
    }

    /**
     * Returns the Java type of the indexed keys.
     *
     * @return the key type
     */
    @Override
    public Class<?> getKeyType() {
        return keyType;
    }

    /**
     * Inserts the key, associating it with the given row index. Null keys are
     * ignored.
     *
     * @param key      the key to insert
     * @param rowIndex the row index to associate with the key
     */
    @Override
    public void insert(Object key, int rowIndex) {
        if (key == null) {
            LOGGER.warn("Attempted to insert null key");
            return;
        }
        Node r = root;
        if (r.keys.size() == (2 * t - 1)) {
            Node s = new Node(false);
            root = s;
            s.children.add(r);
            splitChild(s, 0);
            insertNonFull(s, key, rowIndex);
        } else {
            insertNonFull(r, key, rowIndex);
        }
    }

    private void insertNonFull(Node x, Object key, int rowIndex) {
        int i = findKeyPosition(x, key);
        if (x.isLeaf) {
            insertIntoLeaf(x, i, key, rowIndex);
        } else {
            insertIntoInternal(x, i, key, rowIndex);
        }
        validateNode(x);
    }

    private int findKeyPosition(Node x, Object key) {
        int i = 0;
        while (i < x.keys.size() && compareKeys(key, x.keys.get(i)) > 0) {
            i++;
        }
        return i;
    }

    private void insertIntoLeaf(Node x, int i, Object key, int rowIndex) {
        if (i < x.keys.size() && compareKeys(key, x.keys.get(i)) == 0) {
            x.rowIndices.get(i).add(rowIndex);
            LOGGER.debug("Appended rowIndex {} to key {} at position {}", rowIndex, key, i);
        } else {
            x.keys.add(i, key);
            x.rowIndices.add(i, new ArrayList<>(Collections.singletonList(rowIndex)));
            LOGGER.debug("Inserted new key {} with rowIndex {} at position {}", key, rowIndex, i);
        }
    }

    private void insertIntoInternal(Node x, int i, Object key, int rowIndex) {
        int childIndex = i;
        if (x.children.get(childIndex).keys.size() == (2 * t - 1)) {
            splitChild(x, childIndex);
            if (childIndex < x.keys.size() && compareKeys(key, x.keys.get(childIndex)) > 0) {
                childIndex++;
            }
        }
        insertNonFull(x.children.get(childIndex), key, rowIndex);
    }

    private void splitChild(Node x, int i) {
        Node z = new Node(x.children.get(i).isLeaf);
        Node y = x.children.get(i);
        int mid = t - 1;

        if (y.isLeaf) {
            Object promotedKey = y.keys.get(mid);
            z.keys.addAll(y.keys.subList(mid + 1, y.keys.size()));
            z.rowIndices.addAll(y.rowIndices.subList(mid + 1, y.rowIndices.size()));

            x.keys.add(i, promotedKey);
            x.children.add(i + 1, z);

            y.keys.subList(mid + 1, y.keys.size()).clear();
            y.rowIndices.subList(mid + 1, y.rowIndices.size()).clear();
        } else {
            z.keys.addAll(y.keys.subList(mid + 1, y.keys.size()));
            z.children.addAll(y.children.subList(mid + 1, y.children.size()));

            x.keys.add(i, y.keys.get(mid));
            x.children.add(i + 1, z);

            y.keys.subList(mid, y.keys.size()).clear();
            y.children.subList(mid + 1, y.children.size()).clear();
        }

        validateNode(x);
        validateNode(y);
        validateNode(z);
    }

    /**
     * Removes the association between the key and the given row index. Null
     * keys are ignored.
     *
     * @param key      the key to remove
     * @param rowIndex the row index to remove
     */
    @Override
    public void remove(Object key, int rowIndex) {
        if (key == null) {
            LOGGER.warn("Attempted to remove null key");
            return;
        }
        remove(root, key, rowIndex);
        if (root.keys.isEmpty() && !root.isLeaf) {
            root = root.children.get(0);
        }
    }

    private void remove(Node x, Object key, int rowIndex) {
        validateNode(x);
        int i = findKeyPosition(x, key);

        LOGGER.debug("Removing key={}, rowIndex={}, node keys={}, isLeaf={}, i={}",
                key, rowIndex, x.keys, x.isLeaf, i);

        if (x.isLeaf) {
            if (!removeFromLeaf(x, key, rowIndex)) {
                LOGGER.debug("No matching key={}, rowIndex={} found in leaf node", key, rowIndex);
            }
            return;
        }
        removeFromInternal(x, i, key, rowIndex);
    }

    private boolean removeFromLeaf(Node x, Object key, int rowIndex) {
        for (int j = 0; j < x.keys.size(); j++) {
            if (compareKeys(key, x.keys.get(j)) != 0) {
                continue;
            }
            List<Integer> indices = x.rowIndices.get(j);
            if (!indices.remove(Integer.valueOf(rowIndex))) {
                continue;
            }
            LOGGER.debug("Removed rowIndex {} for key {} at position {}", rowIndex, key, j);
            if (indices.isEmpty()) {
                x.keys.remove(j);
                x.rowIndices.remove(j);
                LOGGER.debug("Removed key {} at position {} as no indices remain", key, j);
            }
            validateNode(x);
            return true;
        }
        return false;
    }

    private void removeFromInternal(Node x, int i, Object key, int rowIndex) {
        if (i < x.keys.size() && compareKeys(key, x.keys.get(i)) == 0) {
            // Key matches separator — try left child first (regular-insert
            // convention), then right child (bulk-load convention).
            remove(x.children.get(i), key, rowIndex);
            remove(x.children.get(i + 1), key, rowIndex);
        } else if (i < x.children.size()) {
            remove(x.children.get(i), key, rowIndex);
        } else {
            LOGGER.debug("No valid child for key={}, i={}, children size={}",
                    key, i, x.children.size());
        }
    }

    private void validateNode(Node x) {
        if (x.isLeaf) {
            validateLeafNode(x);
        } else {
            validateInternalNode(x);
        }
    }

    private void validateLeafNode(Node x) {
        if (x.rowIndices == null || x.rowIndices.size() != x.keys.size()) {
            LOGGER.error("Invalid leaf node: keys={}, rowIndices size={}, rowIndices={}",
                    x.keys, sizeOrNull(x.rowIndices), x.rowIndices);
            throw new IllegalStateException("Leaf node has mismatched keys and rowIndices");
        }
        for (int i = 0; i < x.rowIndices.size(); i++) {
            List<Integer> indices = x.rowIndices.get(i);
            if (indices == null || indices.isEmpty()) {
                LOGGER.error("Invalid leaf node: empty or null rowIndices for key {} at position {}, keys={}, rowIndices={}",
                        x.keys.get(i), i, x.keys, x.rowIndices);
                throw new IllegalStateException("Leaf node has empty or null rowIndices");
            }
        }
    }

    private void validateInternalNode(Node x) {
        if (x.children == null || x.children.size() != x.keys.size() + 1) {
            LOGGER.error("Invalid internal node: keys={}, keys size={}, children={}, children size={}",
                    x.keys, x.keys.size(), x.children, sizeOrNull(x.children));
            throw new IllegalStateException("Internal node has mismatched keys and children");
        }
    }

    private static Integer sizeOrNull(List<?> list) {
        return list == null ? null : list.size();
    }

    /**
     * Returns every row index that holds the given key.
     *
     * @param key the key to look up
     * @return the list of matching row indexes, possibly empty
     */
    @Override
    public List<Integer> search(Object key) {
        return search(root, key);
    }

    private List<Integer> search(Node x, Object key) {
        List<Integer> result = new ArrayList<>();
        if (key == null) {
            return result;
        }
        if (x.isLeaf) {
            for (int i = 0; i < x.keys.size(); i++) {
                if (compareKeys(key, x.keys.get(i)) == 0) {
                    result.addAll(x.rowIndices.get(i));
                }
            }
            return result;
        }
        // Bulk-loaded trees may have the same key as both a separator in this
        // internal node and as data in a child.  When the key matches a
        // separator at position i, the standard B-tree convention is to go
        // right (children[i+1]) because left children hold keys < separator.
        // We therefore search the right child on an exact match.
        int i = 0;
        while (i < x.keys.size() && compareKeys(key, x.keys.get(i)) > 0) {
            i++;
        }
        if (i < x.keys.size() && compareKeys(key, x.keys.get(i)) == 0) {
            // Key matches separator at position i.  Regular-insert trees keep
            // the promoted key in the left child; bulk-loaded trees store it
            // in the right child.  Search both to cover either convention.
            result.addAll(search(x.children.get(i), key));
            result.addAll(search(x.children.get(i + 1), key));
        } else {
            // Key is strictly less than separator at i (or past all separators).
            result.addAll(search(x.children.get(i), key));
        }
        return result;
    }

    /**
     * Returns every row index whose key lies within the inclusive
     * {@code [low, high]} range. Either bound may be {@code null} to indicate
     * an open-ended range ({@code null low} means no lower bound;
     * {@code null high} means no upper bound).
     *
     * @param low  the inclusive lower bound, or {@code null}
     * @param high the inclusive upper bound, or {@code null}
     * @return the list of matching row indexes, possibly empty
     */
    public List<Integer> rangeSearch(Object low, Object high) {
        List<Integer> result = new ArrayList<>();
        rangeSearch(root, low, high, result);
        return result;
    }

    private void rangeSearch(Node x, Object low, Object high, List<Integer> result) {
        if (x.isLeaf) {
            for (int i = 0; i < x.keys.size(); i++) {
                Object key = x.keys.get(i);
                boolean aboveLow = low == null || compareKeys(key, low) >= 0;
                boolean belowHigh = high == null || compareKeys(key, high) <= 0;
                if (aboveLow && belowHigh) {
                    result.addAll(x.rowIndices.get(i));
                }
            }
        } else {
            for (Node child : x.children) {
                rangeSearch(child, low, high, result);
            }
        }
    }

    /**
     * Returns every row index whose key is greater than or equal to
     * {@code low}. Equivalent to {@code rangeSearch(low, null)}.
     */
    public List<Integer> rangeSearchLow(Object low) {
        return rangeSearch(low, null);
    }

    /**
     * Returns every row index whose key is less than or equal to
     * {@code high}. Equivalent to {@code rangeSearch(null, high)}.
     */
    public List<Integer> rangeSearchHigh(Object high) {
        return rangeSearch(null, high);
    }

    /**
     * Bulk-loads the index from pre-sorted data. All key–rowIndex pairs are
     * supplied in ascending key order. Duplicate keys are merged into a single
     * entry with a combined list of row indices. After this call the previous
     * tree is discarded and replaced.
     *
     * @param sortedKeys   sorted keys (ascending)
     * @param sortedRowIdx corresponding row indices (same order as sortedKeys)
     * @throws IllegalArgumentException if lists are empty or have mismatched sizes
     */
    void bulkLoad(List<Object> sortedKeys, List<Integer> sortedRowIdx) {
        if (sortedKeys.size() != sortedRowIdx.size()) {
            throw new IllegalArgumentException("sortedKeys and sortedRowIdx must have the same size");
        }
        int n = sortedKeys.size();
        if (n == 0) {
            this.root = new Node(true);
            return;
        }

        List<Object> mergedKeys = new ArrayList<>();
        List<List<Integer>> mergedIndices = new ArrayList<>();
        mergeDuplicateKeys(sortedKeys, sortedRowIdx, n, mergedKeys, mergedIndices);

        List<Node> leaves = buildLeafNodesFromMerged(mergedKeys, mergedIndices);
        this.root = buildInternalLevels(leaves);
    }

    private void mergeDuplicateKeys(List<Object> sortedKeys, List<Integer> sortedRowIdx, int n,
                                    List<Object> mergedKeys, List<List<Integer>> mergedIndices) {
        Object prevKey = sortedKeys.get(0);
        List<Integer> currentIndices = new ArrayList<>();
        currentIndices.add(sortedRowIdx.get(0));
        for (int i = 1; i < n; i++) {
            Object key = sortedKeys.get(i);
            if (compareKeys(key, prevKey) == 0) {
                currentIndices.add(sortedRowIdx.get(i));
            } else {
                mergedKeys.add(prevKey);
                mergedIndices.add(currentIndices);
                prevKey = key;
                currentIndices = new ArrayList<>();
                currentIndices.add(sortedRowIdx.get(i));
            }
        }
        mergedKeys.add(prevKey);
        mergedIndices.add(currentIndices);
    }

    private List<Node> buildLeafNodesFromMerged(List<Object> mergedKeys, List<List<Integer>> mergedIndices) {
        int leafCapacity = 2 * t - 1;
        List<Node> leaves = new ArrayList<>();
        Node currentLeaf = new Node(true);
        for (int i = 0; i < mergedKeys.size(); i++) {
            currentLeaf.keys.add(mergedKeys.get(i));
            currentLeaf.rowIndices.add(mergedIndices.get(i));
            if (currentLeaf.keys.size() == leafCapacity || i == mergedKeys.size() - 1) {
                leaves.add(currentLeaf);
                if (i < mergedKeys.size() - 1) {
                    currentLeaf = new Node(true);
                }
            }
        }
        return leaves;
    }

    private Node buildInternalLevels(List<Node> currentLevel) {
        int leafCapacity = 2 * t - 1;
        while (currentLevel.size() > 1) {
            List<Node> nextLevel = new ArrayList<>();
            int i = 0;
            while (i < currentLevel.size()) {
                Node parent = new Node(false);
                parent.children.add(currentLevel.get(i));
                i++;
                while (parent.keys.size() < leafCapacity && i < currentLevel.size()) {
                    parent.keys.add(extractFirstKey(currentLevel.get(i)));
                    parent.children.add(currentLevel.get(i));
                    i++;
                }
                nextLevel.add(parent);
            }
            currentLevel = nextLevel;
        }
        return currentLevel.get(0);
    }

    /**
     * Extracts the leftmost (smallest) key from a subtree.
     */
    private Object extractFirstKey(Node node) {
        if (node.isLeaf) {
            return node.keys.get(0);
        }
        return extractFirstKey(node.children.get(0));
    }
    
    /**
     * Extracts the rightmost (largest) key from a subtree.
     */
    private Object extractLastKey(Node node) {
        if (node.isLeaf) {
            return node.keys.get(node.keys.size() - 1);
        }
        return extractLastKey(node.children.get(node.children.size() - 1));
    }
    
    private int compareKeys(Object k1, Object k2) {
        if (k1 instanceof Comparable ck1 && k2 instanceof Comparable) {
            @SuppressWarnings("unchecked")
            Comparable<Object> c1 = (Comparable<Object>) ck1;
            return c1.compareTo(k2);
        }
        return String.valueOf(k1).compareTo(String.valueOf(k2));
    }
    
    /**
     * Loads parallel index scan configuration from config.properties.
     */
    private static void loadParallelIndexScanConfig() {
        parallelIndexScanThreshold = ConfigLoader.getLong("parallel.index.scan.threshold", 10000);
    }
    
    /**
     * Returns every row index whose key lies within the inclusive
     * {@code [low, high]} range using parallel processing when beneficial.
     * Either bound may be {@code null} to indicate an open-ended range.
     *
     * @param low  the inclusive lower bound, or {@code null}
     * @param high the inclusive upper bound, or {@code null}
     * @return the list of matching row indexes, possibly empty
     */
    public List<Integer> rangeSearchParallel(Object low, Object high) {
        // Estimate the number of results to decide whether to use parallel processing
        // For now, we use a heuristic based on tree depth and node sizes
        long estimatedSize = estimateRangeSize(low, high);
        if (estimatedSize < parallelIndexScanThreshold) {
            // Use sequential scan for small ranges
            return rangeSearch(low, high);
        }
        
        // Use parallel scan for large ranges
        return executeParallelRangeSearch(low, high);
    }
    
    /**
     * Returns every row index whose key is greater than or equal to
     * {@code low} using parallel processing when beneficial.
     */
    public List<Integer> rangeSearchLowParallel(Object low) {
        long estimatedSize = estimateRangeSizeLow(low);
        if (estimatedSize < parallelIndexScanThreshold) {
            return rangeSearchLow(low);
        }
        return executeParallelRangeSearchLow(low);
    }
    
    /**
     * Returns every row index whose key is less than or equal to
     * {@code high} using parallel processing when beneficial.
     */
    public List<Integer> rangeSearchHighParallel(Object high) {
        long estimatedSize = estimateRangeSizeHigh(high);
        if (estimatedSize < parallelIndexScanThreshold) {
            return rangeSearchHigh(high);
        }
        return executeParallelRangeSearchHigh(high);
    }
    
    /**
     * Estimates the number of keys in the given range.
     * This is a simplified estimation - we count keys in the tree.
     */
    private long estimateRangeSize(Object low, Object high) {
        // For null bounds, we scan the entire index
        if (low == null && high == null) {
            return countAllKeys(root);
        }
        
        // For bounded ranges, we estimate by sampling
        return estimateBoundedRangeSize(root, low, high);
    }
    
    /**
     * Estimates the number of keys >= low.
     */
    private long estimateRangeSizeLow(Object low) {
        if (low == null) {
            return countAllKeys(root);
        }
        return countKeysAbove(root, low);
    }
    
    /**
     * Estimates the number of keys <= high.
     */
    private long estimateRangeSizeHigh(Object high) {
        if (high == null) {
            return countAllKeys(root);
        }
        return countKeysBelow(root, high);
    }
    
    /**
     * Counts all keys in the subtree rooted at the given node.
     */
    private long countAllKeys(Node node) {
        if (node == null) return 0;
        long count = node.keys.size();
        if (!node.isLeaf) {
            for (Node child : node.children) {
                count += countAllKeys(child);
            }
        }
        return count;
    }
    
    /**
     * Counts keys that are >= low in the subtree.
     */
    private long countKeysAbove(Node node, Object low) {
        if (node == null) return 0;
        return node.isLeaf ? countLeafKeysAbove(node, low) : countInternalKeysAbove(node, low);
    }

    private long countLeafKeysAbove(Node leaf, Object low) {
        long count = 0;
        for (int i = 0; i < leaf.keys.size(); i++) {
            if (compareKeys(leaf.keys.get(i), low) >= 0) {
                count++;
            }
        }
        return count;
    }

    private long countInternalKeysAbove(Node node, Object low) {
        long count = 0;
        for (int i = 0; i < node.keys.size(); i++) {
            if (compareKeys(node.keys.get(i), low) >= 0) {
                // This key and all keys in right subtree are >= low
                count += countAllKeys(node.children.get(i + 1));
                count++; // count this key
            } else {
                // Check left subtree
                count += countKeysAbove(node.children.get(i), low);
            }
        }
        // Check last child
        count += countKeysAbove(node.children.get(node.children.size() - 1), low);
        return count;
    }
    
    /**
     * Counts keys that are <= high in the subtree.
     */
    private long countKeysBelow(Node node, Object high) {
        if (node == null) return 0;
        return node.isLeaf ? countLeafKeysBelow(node, high) : countInternalKeysBelow(node, high);
    }

    private long countLeafKeysBelow(Node leaf, Object high) {
        long count = 0;
        for (int i = 0; i < leaf.keys.size(); i++) {
            if (compareKeys(leaf.keys.get(i), high) <= 0) {
                count++;
            }
        }
        return count;
    }

    private long countInternalKeysBelow(Node node, Object high) {
        long count = 0;
        for (int i = 0; i < node.keys.size(); i++) {
            if (compareKeys(node.keys.get(i), high) > 0) {
                // This key and all keys in right subtree are > high
                count += countKeysBelow(node.children.get(i), high);
            } else {
                // This key and all keys in left subtree are <= high
                count += countAllKeys(node.children.get(i));
                count++; // count this key
            }
        }
        // Check last child
        count += countKeysBelow(node.children.get(node.children.size() - 1), high);
        return count;
    }
    
    /**
     * Estimates the number of keys in a bounded range [low, high].
     */
    private long estimateBoundedRangeSize(Node node, Object low, Object high) {
        if (node == null) return 0;
        return node.isLeaf ? countKeysInRange(node, low, high) : countKeysInSubtrees(node, low, high);
    }

    private long countKeysInRange(Node leaf, Object low, Object high) {
        long count = 0;
        for (int i = 0; i < leaf.keys.size(); i++) {
            Object key = leaf.keys.get(i);
            if (isKeyInRange(key, low, high)) {
                count++;
            }
        }
        return count;
    }

    private boolean isKeyInRange(Object key, Object low, Object high) {
        boolean aboveLow = low == null || compareKeys(key, low) >= 0;
        boolean belowHigh = high == null || compareKeys(key, high) <= 0;
        return aboveLow && belowHigh;
    }

    private long countKeysInSubtrees(Node internal, Object low, Object high) {
        long count = 0;
        for (int i = 0; i < internal.children.size(); i++) {
            if (subtreeMayOverlapRange(internal.children.get(i), low, high)) {
                count += estimateBoundedRangeSize(internal.children.get(i), low, high);
            }
        }
        return count;
    }

    private boolean subtreeMayOverlapRange(Node subtree, Object low, Object high) {
        Object subtreeMin = extractFirstKey(subtree);
        Object subtreeMax = extractLastKey(subtree);
        boolean minInRange = (low == null || compareKeys(subtreeMin, low) >= 0) &&
                            (high == null || compareKeys(subtreeMin, high) <= 0);
        boolean maxInRange = (low == null || compareKeys(subtreeMax, low) >= 0) &&
                            (high == null || compareKeys(subtreeMax, high) <= 0);
        boolean rangeOverlap = compareKeys(subtreeMin, high) <= 0 && 
                              compareKeys(subtreeMax, low) >= 0;
        return minInRange || maxInRange || rangeOverlap;
    }
    
    /**
     * Executes parallel range search by dividing work among subtrees.
     */
    private List<Integer> executeParallelRangeSearch(Object low, Object high) {
        Node currentRoot = this.root;
        if (currentRoot == null || currentRoot.isLeaf) {
            return rangeSearch(low, high);
        }
        List<RangeSearchTask> tasks = buildRangeSearchTasks(currentRoot, low, high);
        if (tasks.size() <= 1) {
            return rangeSearch(low, high);
        }
        return executeParallelTasks(tasks, () -> rangeSearch(low, high));
    }

    /**
     * Executes parallel range search for keys >= low.
     */
    private List<Integer> executeParallelRangeSearchLow(Object low) {
        Node currentRoot = this.root;
        if (currentRoot == null || currentRoot.isLeaf) {
            return rangeSearchLow(low);
        }
        List<RangeSearchTask> tasks = buildRangeSearchTasks(currentRoot, low, null);
        if (tasks.size() <= 1) {
            return rangeSearchLow(low);
        }
        return executeParallelTasks(tasks, () -> rangeSearchLow(low));
    }

    /**
     * Executes parallel range search for keys <= high.
     */
    private List<Integer> executeParallelRangeSearchHigh(Object high) {
        Node currentRoot = this.root;
        if (currentRoot == null || currentRoot.isLeaf) {
            return rangeSearchHigh(high);
        }
        List<RangeSearchTask> tasks = buildRangeSearchTasks(currentRoot, null, high);
        if (tasks.size() <= 1) {
            return rangeSearchHigh(high);
        }
        return executeParallelTasks(tasks, () -> rangeSearchHigh(high));
    }

    private List<RangeSearchTask> buildRangeSearchTasks(Node root, Object low, Object high) {
        List<RangeSearchTask> tasks = new ArrayList<>();
        for (int i = 0; i < root.children.size(); i++) {
            Node child = root.children.get(i);
            if (subtreeMayContainInRange(child, low, high)) {
                tasks.add(new RangeSearchTask(child, low, high, this));
            }
        }
        return tasks;
    }

    private List<Integer> executeParallelTasks(List<RangeSearchTask> tasks, Supplier<List<Integer>> fallback) {
        List<List<Integer>> results;
        try {
            results = ((ExecutorService) INDEX_SCAN_POOL).invokeAll(tasks).stream()
                    .map(future -> {
                        return getFutureResult(future);
                    })
                    .filter(Objects::nonNull)
                    .collect(Collectors.toList());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return fallback.get();
        } catch (RuntimeException e) {
            return fallback.get();
        }
        List<Integer> mergedResult = new ArrayList<>();
        for (List<Integer> result : results) {
            mergedResult.addAll(result);
        }
        return mergedResult;
    }
    
    /**
     * Extracts the result from a Future, handling exceptions appropriately.
     */
    private List<Integer> getFutureResult(Future<List<Integer>> future) {
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Collections.emptyList();
        } catch (Exception e) {
            throw new QuerySyntaxException("", e.getMessage());
        }
    }
    
    /**
     * Checks if a subtree might contain keys in the specified range.
     */
    private boolean subtreeMayContainInRange(Node node, Object low, Object high) {
        if (node == null) return false;
        
        Object minKey = extractFirstKey(node);
        Object maxKey = extractLastKey(node);
        
        boolean minTooHigh = high != null && compareKeys(minKey, high) > 0;
        boolean maxTooLow = low != null && compareKeys(maxKey, low) < 0;
        
        return !(minTooHigh || maxTooLow);
    }
    
    /**
     * Task for searching a range in a subtree.
     */
    private static class RangeSearchTask implements Callable<List<Integer>> {
        private final Node node;
        private final Object low;
        private final Object high;
        private final BTreeIndex index;
        
        RangeSearchTask(Node node, Object low, Object high, BTreeIndex index) {
            this.node = node;
            this.low = low;
            this.high = high;
            this.index = index;
        }
        
        @Override
        public List<Integer> call() {
            List<Integer> result = new ArrayList<>();
            index.rangeSearch(node, low, high, result);
            return result;
        }
    }
}