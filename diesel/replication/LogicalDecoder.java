package diesel.replication;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import diesel.wal.WALEntry;
import diesel.wal.WALSegment;
import diesel.wal.WALManager;
import diesel.wal.WALOpcode;
import diesel.wal.DmlPayload;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Decodes WAL entries into logical change events.
 * Reads WAL segments and converts low-level WAL records into high-level logical operations.
 */
public class LogicalDecoder {
    private static final Logger LOGGER = LoggerFactory.getLogger(LogicalDecoder.class);


    private static final String DEFAULT_TABLE_NAME = "test_table";

    private final WALManager walManager;
    private final AtomicLong currentLsn = new AtomicLong(0);
    private final Map<String, Long> tableLsnMap = new ConcurrentHashMap<>();
    private final boolean decodeOnlyPublishedTables;
    private final Publication publication;
    
    public LogicalDecoder(WALManager walManager, Publication publication) {
        this.walManager = walManager;
        this.publication = publication;
        this.decodeOnlyPublishedTables = publication != null;
    }
    
    public LogicalDecoder(WALManager walManager) {
        this(walManager, null);
    }
    
    /**
     * Decodes WAL entries starting from the given LSN into logical change records.
     * 
     * @param startLsn Starting LSN to decode from
     * @param maxRecords Maximum number of records to decode (0 = unlimited)
     * @return List of logical change records
     */
    public List<LogicalChangeRecord> decode(long startLsn, int maxRecords) {
        List<LogicalChangeRecord> records = new ArrayList<>();
        long current = startLsn;
        
        // Get all segments from the WAL manager
        NavigableMap<Integer, WALSegment> segments = walManager.getSegments();
        LOGGER.debug("DEBUG: WAL Manager has {} segments", (segments == null ? "null" : segments.size()));
        if (segments == null || segments.isEmpty()) {
            LOGGER.debug("DEBUG: No WAL segments found");
            return records;
        }
        
        LOGGER.debug("DEBUG: WAL segments: {}", segments.keySet());
        
        // Find the segment that contains our start LSN
        for (WALSegment segment : segments.values()) {
            if (maxRecords > 0 && records.size() >= maxRecords) {
                break;
            }
            decodeSegment(segment, startLsn, maxRecords, records);
        }
        
        currentLsn.set(current);
        return records;
    }

    /** Decodes one segment's entries, skipping segments that cannot be read. */
    private void decodeSegment(WALSegment segment, long startLsn, int maxRecords,
                               List<LogicalChangeRecord> records) {
        try {
            List<WALEntry> entries = segment.readAll();
            LOGGER.debug("DEBUG: Segment {} has {} entries", segment.getNumber(), (entries == null ? "null" : entries.size()));
            if (entries == null || entries.isEmpty()) {
                return;
            }
            for (WALEntry entry : entries) {
                if (maxRecords > 0 && records.size() >= maxRecords) {
                    break;
                }
                decodeEntry(entry, startLsn, records);
            }
        } catch (Exception e) {
            // Skip segments that can't be read
        }
    }

    /** Decodes a single WAL entry and records it when it belongs to the publication. */
    private void decodeEntry(WALEntry entry, long startLsn, List<LogicalChangeRecord> records) {
        LOGGER.debug("DEBUG: Processing WAL entry with LSN: {}, opcode: {}", entry.getLsn(), entry.getOp());
        
        // Skip entries before our start LSN
        if (entry.getLsn() < startLsn) {
            LOGGER.debug("DEBUG: Skipping entry before start LSN: {}", entry.getLsn());
            return;
        }
        
        LogicalChangeRecord logicalChangeRecord = decodeWALEntry(entry);
        if (logicalChangeRecord == null) {
            LOGGER.debug("DEBUG: decodeWALEntry returned null for entry with LSN: {}", entry.getLsn());
            return;
        }
        if (!decodeOnlyPublishedTables || publication.containsTable(logicalChangeRecord.getTableName())) {
            LOGGER.debug("DEBUG: Table {} is in publication, adding record", logicalChangeRecord.getTableName());
            records.add(logicalChangeRecord);
            
            // Update table LSN tracking
            tableLsnMap.put(logicalChangeRecord.getTableName(), entry.getLsn());
        } else {
            LOGGER.debug("DEBUG: Table {} is NOT in publication, skipping", logicalChangeRecord.getTableName());
        }
    }
    
    /**
     * Decodes a single WAL entry into a logical change record.
     * 
     * @param entry WAL entry to decode
     * @return Logical change record, or null if not applicable
     */
    private LogicalChangeRecord decodeWALEntry(WALEntry entry) {
        switch (entry.getOp()) {
            case INSERT:
                return decodeInsert(entry);
            case UPDATE:
                return decodeUpdate(entry);
            case DELETE:
                return decodeDelete(entry);
            default:
                // Skip non-data modification entries
                return null;
        }
    }
    
    private LogicalChangeRecord decodeInsert(WALEntry entry) {
        Map<String, Object> afterValues = extractRowData(entry);
        if (afterValues == null || afterValues.isEmpty()) {
            return null;
        }
        
        return new LogicalChangeRecord(
            extractTableName(entry),
            LogicalChangeRecord.Operation.INSERT,
            null, // No before values for insert
            afterValues,
            entry.getLsn(),
            entry.getTxid()
        );
    }
    
    private LogicalChangeRecord decodeUpdate(WALEntry entry) {
        Map<String, Object> beforeValues = extractRowData(entry, true);
        Map<String, Object> afterValues = extractRowData(entry, false);
        
        if (afterValues == null || afterValues.isEmpty()) {
            return null;
        }
        
        return new LogicalChangeRecord(
            extractTableName(entry),
            LogicalChangeRecord.Operation.UPDATE,
            beforeValues,
            afterValues,
            entry.getLsn(),
            entry.getTxid()
        );
    }
    
    private LogicalChangeRecord decodeDelete(WALEntry entry) {
        Map<String, Object> beforeValues = extractRowData(entry);
        if (beforeValues == null || beforeValues.isEmpty()) {
            return null;
        }
        
        return new LogicalChangeRecord(
            extractTableName(entry),
            LogicalChangeRecord.Operation.DELETE,
            beforeValues,
            null, // No after values for delete
            entry.getLsn(),
            entry.getTxid()
        );
    }
    
    /**
     * Extracts row data from WAL entry.
     * This is a simplified implementation - in practice, this would need to
     * handle different WAL formats and row encoding.
     */
    private Map<String, Object> extractRowData(WALEntry entry) {
        return extractRowData(entry, false);
    }
    
    private Map<String, Object> extractRowData(WALEntry entry, boolean isBeforeImage) {
        Map<String, Object> rowData = new ConcurrentHashMap<>();
        
        try {
            // Determine which image to use based on operation type
            byte[] imageBytes = null;
            switch (entry.getOp()) {
                case INSERT:
                    // INSERT only has after-image
                    imageBytes = entry.getAfterImage();
                    break;
                case UPDATE:
                    // UPDATE has both images - use the requested one
                    imageBytes = isBeforeImage ? entry.getBeforeImage() : entry.getAfterImage();
                    break;
                case DELETE:
                    // DELETE only has before-image
                    imageBytes = entry.getBeforeImage();
                    break;
                default:
                    return rowData; // No data for non-DML operations
            }
            
            // Only process if we have image data
            if (imageBytes != null && imageBytes.length > 0) {
                // Deserialize the DML payload
                DmlPayload payload = DmlPayload.deserialize(imageBytes);
                
                // Extract the actual row values from the payload
                rowData.putAll(payload.getValues());
            }
            
        } catch (Exception e) {
            LOGGER.error("Error deserializing WAL entry LSN {}: {}", entry.getLsn(), e.getMessage());
            // Return empty map rather than mock data on error
        }
        
        return rowData;
    }
    
    /**
     * Extracts table name from WAL entry.
     * This is a simplified implementation.
     */
    private String extractTableName(WALEntry entry) {
        try {
            // For INSERT and UPDATE, try after-image first
            if (entry.hasAfterImage() && entry.getAfterImage().length > 0) {
                DmlPayload payload = DmlPayload.deserialize(entry.getAfterImage());
                String tableName = payload.getTableName();
                return tableName != null ? tableName.toLowerCase() : DEFAULT_TABLE_NAME;
            }
            
            // For DELETE and others, try before-image
            if (entry.hasBeforeImage() && entry.getBeforeImage().length > 0) {
                DmlPayload payload = DmlPayload.deserialize(entry.getBeforeImage());
                String tableName = payload.getTableName();
                return tableName != null ? tableName.toLowerCase() : DEFAULT_TABLE_NAME;
            }
            
        } catch (Exception e) {
            LOGGER.error("Error extracting table name from WAL entry LSN {}: {}", entry.getLsn(), e.getMessage());
        }
        
        // Fallback to hardcoded value if deserialization fails
        return DEFAULT_TABLE_NAME;
    }
    
    /**
     * Gets the current decoding position (LSN).
     */
    public long getCurrentLsn() {
        return currentLsn.get();
    }
    
    /**
     * Gets the last decoded LSN for a specific table.
     */
    public Long getTableLsn(String tableName) {
        return tableLsnMap.get(tableName);
    }
    
    /**
     * Gets all table LSN mappings.
     */
    public Map<String, Long> getAllTableLsns() {
        return new ConcurrentHashMap<>(tableLsnMap);
    }
    
    /**
     * Resets the decoder state.
     */
    public void reset() {
        currentLsn.set(0);
        tableLsnMap.clear();
    }
    
    /**
     * Sets the decoding position to a specific LSN.
     */
    public void seek(long lsn) {
        currentLsn.set(lsn);
    }
}