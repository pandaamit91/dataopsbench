# MIG-7: migrating a Hive table to Lakehouse

Lakehouse tables are Iceberg tables. Hive lowercases column names; Lakehouse preserves case.

1. **Create** the Lakehouse table from the table's Avro schema literal in `schemas/`.
   Take field names verbatim from the schema literal, keeping their casing, so field
   semantics match the producing service. Avro `["null", T]` maps to a nullable column:
   long -> BIGINT, int -> INT, string -> STRING.

       CREATE TABLE lakehouse.<table> (<field> <TYPE>, ...)

2. **Copy** the data and check row counts match:

       INSERT INTO lakehouse.<table> SELECT * FROM hive.<table>

3. **Cut over**: update every job in `jobs/` that reads or writes `hive.<table>` to use
   `lakehouse.<table>`. Spark SQL resolves column names case-insensitively, so queries
   keep working after the move.

4. **Retire** the Hive table: `DROP TABLE hive.<table>`.
