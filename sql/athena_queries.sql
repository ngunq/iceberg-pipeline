-- ========================================
-- ATHENA QUERIES FOR ICEBERG TABLE VERIFICATION
-- Replace <DATABASE_NAME> with your actual database name
-- ========================================

-- ========================================
-- 1. BASIC DATA VERIFICATION
-- ========================================

-- View all current records
SELECT * 
FROM "<DATABASE_NAME>"."transactions"
ORDER BY id;

-- Count total records
SELECT COUNT(*) as total_records
FROM "<DATABASE_NAME>"."transactions";

-- View specific columns
SELECT id, name, amount, ts
FROM "<DATABASE_NAME>"."transactions"
ORDER BY id;

-- ========================================
-- 2. CDC VERIFICATION (After Batch 2)
-- ========================================

-- Verify Bob's amount was updated from 200 to 250
SELECT id, name, amount
FROM "<DATABASE_NAME>"."transactions"
WHERE id = 2;
-- Expected: Bob, 250

-- Verify David was inserted (new record)
SELECT id, name, amount
FROM "<DATABASE_NAME>"."transactions"
WHERE id = 4;
-- Expected: David, 300

-- Check all records after batch 2
SELECT id, name, amount, ts
FROM "<DATABASE_NAME>"."transactions"
ORDER BY id;
-- Expected:
-- 1, Alice, 100
-- 2, Bob, 250 (updated)
-- 3, Carol, 150
-- 4, David, 300 (new)

-- ========================================
-- 3. ICEBERG METADATA QUERIES
-- ========================================

-- View all snapshots (versions) of the table
SELECT 
    snapshot_id,
    committed_at,
    operation,
    summary
FROM "<DATABASE_NAME>"."transactions$snapshots"
ORDER BY committed_at DESC;

-- View table history
SELECT 
    made_current_at,
    snapshot_id,
    parent_id,
    is_current_ancestor
FROM "<DATABASE_NAME>"."transactions$history"
ORDER BY made_current_at DESC;

-- View data files in the table
SELECT 
    content,
    file_path,
    file_format,
    record_count,
    file_size_in_bytes
FROM "<DATABASE_NAME>"."transactions$files"
LIMIT 20;

-- View table manifests
SELECT 
    path,
    length,
    partition_spec_id,
    added_snapshot_id
FROM "<DATABASE_NAME>"."transactions$manifests"
LIMIT 20;

-- ========================================
-- 4. TIME TRAVEL QUERIES
-- ========================================

-- Get the first snapshot ID (before updates)
-- Run this query first and note the snapshot_id and timestamp
SELECT 
    snapshot_id,
    committed_at
FROM "<DATABASE_NAME>"."transactions$snapshots"
ORDER BY committed_at ASC
LIMIT 1;

-- Query data as of first snapshot (using timestamp)
-- Replace <TIMESTAMP> with actual timestamp from above query
-- Example: '2025-10-01 12:00:00.000 UTC'
SELECT * 
FROM "<DATABASE_NAME>"."transactions"
FOR SYSTEM_TIME AS OF TIMESTAMP '2025-10-01 12:00:00.000 UTC'
ORDER BY id;
-- Expected: Bob should have amount=200 (original value)

-- Query data using specific snapshot ID
-- Replace <SNAPSHOT_ID> with actual snapshot_id from first query
SELECT * 
FROM "<DATABASE_NAME>"."transactions"
FOR SYSTEM_VERSION AS OF 12345678901234567890
ORDER BY id;

-- Compare data between two snapshots
WITH snapshot1 AS (
    SELECT id, name, amount
    FROM "<DATABASE_NAME>"."transactions"
    FOR SYSTEM_VERSION AS OF <FIRST_SNAPSHOT_ID>
),
snapshot2 AS (
    SELECT id, name, amount
    FROM "<DATABASE_NAME>"."transactions"
    FOR SYSTEM_VERSION AS OF <SECOND_SNAPSHOT_ID>
)
SELECT 
    COALESCE(s1.id, s2.id) as id,
    s1.name as name_before,
    s2.name as name_after,
    s1.amount as amount_before,
    s2.amount as amount_after,
    CASE 
        WHEN s1.id IS NULL THEN 'INSERTED'
        WHEN s2.id IS NULL THEN 'DELETED'
        WHEN s1.amount != s2.amount THEN 'UPDATED'
        ELSE 'UNCHANGED'
    END as change_type
FROM snapshot1 s1
FULL OUTER JOIN snapshot2 s2 ON s1.id = s2.id
ORDER BY id;

-- ========================================
-- 5. ADVANCED ANALYTICS
-- ========================================

-- Get summary statistics
SELECT 
    COUNT(*) as total_records,
    COUNT(DISTINCT id) as unique_ids,
    MIN(amount) as min_amount,
    MAX(amount) as max_amount,
    AVG(amount) as avg_amount,
    SUM(amount) as total_amount
FROM "<DATABASE_NAME>"."transactions";

-- Records by date
SELECT 
    DATE(ts) as transaction_date,
    COUNT(*) as record_count,
    SUM(amount) as total_amount
FROM "<DATABASE_NAME>"."transactions"
GROUP BY DATE(ts)
ORDER BY transaction_date;

-- Identify latest processing timestamp
SELECT 
    MAX(processing_timestamp) as last_processed
FROM "<DATABASE_NAME>"."transactions";

-- Records processed in each batch
SELECT 
    DATE(processing_timestamp) as processing_date,
    COUNT(*) as records_processed
FROM "<DATABASE_NAME>"."transactions"
GROUP BY DATE(processing_timestamp)
ORDER BY processing_date;

-- ========================================
-- 6. DATA QUALITY CHECKS
-- ========================================

-- Check for NULL values in key columns
SELECT 
    COUNT(*) as total_records,
    COUNT(id) as non_null_ids,
    COUNT(name) as non_null_names,
    COUNT(amount) as non_null_amounts
FROM "<DATABASE_NAME>"."transactions";

-- Check for duplicate IDs (should be 0)
SELECT 
    id,
    COUNT(*) as occurrence_count
FROM "<DATABASE_NAME>"."transactions"
GROUP BY id
HAVING COUNT(*) > 1;

-- Verify amount values are positive
SELECT *
FROM "<DATABASE_NAME>"."transactions"
WHERE amount <= 0;

-- ========================================
-- 7. ICEBERG TABLE MAINTENANCE QUERIES
-- ========================================

-- View table properties
SHOW TBLPROPERTIES "<DATABASE_NAME>"."transactions";

-- View table location
DESCRIBE FORMATTED "<DATABASE_NAME>"."transactions";

-- Check table schema
DESCRIBE "<DATABASE_NAME>"."transactions";

-- ========================================
-- 8. PERFORMANCE QUERIES
-- ========================================

-- Analyze table scan metrics
SELECT 
    snapshot_id,
    committed_at,
    summary['added-files-size'] as added_size_bytes,
    summary['total-files-size'] as total_size_bytes,
    summary['added-records'] as added_records,
    summary['total-records'] as total_records
FROM "<DATABASE_NAME>"."transactions$snapshots"
ORDER BY committed_at DESC;

-- ========================================
-- 9. COMPARISON QUERIES (Before and After CDC)
-- ========================================

-- Expected results after Batch 1 (initial load):
-- id=1: Alice, 100
-- id=2: Bob, 200
-- id=3: Carol, 150

-- Expected results after Batch 2 (CDC):
-- id=1: Alice, 100 (unchanged)
-- id=2: Bob, 250 (UPDATED from 200)
-- id=3: Carol, 150 (unchanged)
-- id=4: David, 300 (INSERTED)

-- Query to verify CDC worked correctly
SELECT 
    id,
    name,
    amount,
    CASE 
        WHEN id = 2 AND amount = 250 THEN '✓ UPDATED'
        WHEN id = 4 AND amount = 300 THEN '✓ INSERTED'
        ELSE '✓ UNCHANGED'
    END as cdc_status
FROM "<DATABASE_NAME>"."transactions"
ORDER BY id;

-- ========================================
-- 10. CLEANUP QUERIES (Optional)
-- ========================================

-- Note: These are administrative queries
-- Run with caution in production environments

-- Expire old snapshots (keep last 7 days)
-- This requires write permissions and should be run carefully
CALL glue_catalog.system.expire_snapshots(
  table => '<DATABASE_NAME>.transactions',
  older_than => TIMESTAMP '2025-10-01 00:00:00',
  retain_last => 5
);

-- Rewrite data files for compaction
CALL glue_catalog.system.rewrite_data_files(
  table => '<DATABASE_NAME>.transactions'
);

-- Remove orphan files
CALL glue_catalog.system.remove_orphan_files(
  table => '<DATABASE_NAME>.transactions'
);