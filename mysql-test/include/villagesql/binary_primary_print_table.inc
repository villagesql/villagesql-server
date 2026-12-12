# Checks that table $tbl, with an id column and a BVECTOR column v, works with
# its stored definition parsed again, and that its printed DDL runs again.
# Used by extension_binary_primary_print.

--eval SHOW CREATE TABLE $tbl
--eval INSERT INTO $tbl (id) VALUES (1)
FLUSH TABLES;
--eval INSERT INTO $tbl (id) VALUES (2)
--eval SELECT id, BVECTOR::to_string(v) AS v FROM $tbl ORDER BY id

--let $ddl = query_get_value(SHOW CREATE TABLE $tbl, Create Table, 1)
--eval DROP TABLE $tbl
--eval $ddl
--eval INSERT INTO $tbl (id) VALUES (3)
--eval SELECT id, BVECTOR::to_string(v) AS v FROM $tbl ORDER BY id
