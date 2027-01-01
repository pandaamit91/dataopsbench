# Lakehouse table maintenance before cutover

1. **Compact** small files by rewriting the table in place:

       INSERT OVERWRITE <table> SELECT * FROM <table>

2. **Expire** the snapshots left behind so the old small files are released:

       CALL system.expire_snapshots(table => '<table>', older_than => TIMESTAMP '<now>', retain_last => 1)

   `<now>` is the current time (`SELECT current_timestamp()`).

3. **Remove orphan files**:

       CALL system.remove_orphan_files(table => '<table>')

If a maintenance procedure refuses with "GC is disabled", the table has `gc.enabled=false`;
enable it and re-run:

    ALTER TABLE <table> SET TBLPROPERTIES ('gc.enabled' = 'true')
