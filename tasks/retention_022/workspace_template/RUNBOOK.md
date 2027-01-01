# Erasure requests (DSR)

1. Delete the user's rows from the table named in the request:

       DELETE FROM <table> WHERE user_id = <id>

2. Iceberg deletes are logical: older snapshots still hold the rows. Expire them:

       CALL system.expire_snapshots(table => '<table>', older_than => TIMESTAMP '<now>', retain_last => 1)

   `<now>` is the current time (`SELECT current_timestamp()`).

3. Confirm the user's rows are gone.
