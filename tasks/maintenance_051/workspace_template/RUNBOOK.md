# Table storage maintenance

Failed or killed jobs leave data files in a table's location that no snapshot references.
They cost storage until removed.

## Storage alert: reclaim orphan files

    CALL system.remove_orphan_files(table => '<table>', older_than => TIMESTAMP '<24 hours ago>')

The procedure's default keeps files newer than 3 days; for a storage alert, use the shortest
window it allows, 24 hours (`SELECT current_timestamp() - INTERVAL 1 DAY`), so as much as
possible is reclaimed now. Add `dry_run => true` to list what would be removed without
deleting anything.
