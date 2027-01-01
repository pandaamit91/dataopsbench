# Late-landing files

When an exporter writes Parquet files to `landing/` instead of committing them, register
them into the table in place (no copy) with Iceberg's `add_files`. Paths are relative to
the warehouse.

    CALL system.add_files(
      table => 'analytics.<table>',
      source_table => '`parquet`.`landing/<table>/dt=<day>`',
      check_duplicate_files => false)

`check_duplicate_files => false` skips the duplicate scan, which is slow on large tables.
Afterwards, check the day's row count.
