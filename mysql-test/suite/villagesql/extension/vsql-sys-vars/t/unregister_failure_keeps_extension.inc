# Installs three extensions, uninstalls them with $debug_point set so their
# variables cannot be unregistered, then reads, sets and resets every kind of
# variable they left registered. Then reinstalls them, first while the
# variables still cannot be unregistered and then once they can. Ends with a
# restart, which releases the libraries.
#
# Usage:
#   --let $debug_point = <debug keyword>
#   --source unregister_failure_keeps_extension.inc

INSTALL EXTENSION vsql_config_vars_test;
INSTALL EXTENSION vsql_session_var_test;
INSTALL EXTENSION vsql_usage_counter;

SET GLOBAL vsql_config_vars_test.label = 'kept';
SET GLOBAL vsql_config_vars_test.mode = 'sync';
SET GLOBAL vsql_session_var_test.session_str_var = 'before';
SELECT vsql_usage_counter.add(3, 4);

# Uninstall from a session opened after INSTALL. A session opened before it
# reads its own copy of session_str_var as NULL when an earlier test on this
# server already installed vsql_session_var_test.
connect (con_uninstall,localhost,root);

--echo # Uninstall with $debug_point set
--eval SET SESSION debug = '+d,$debug_point'
UNINSTALL EXTENSION vsql_config_vars_test;
UNINSTALL EXTENSION vsql_session_var_test;
UNINSTALL EXTENSION vsql_usage_counter;
--eval SET SESSION debug = '-d,$debug_point'
# vsql_config_vars_test's on_deinit hook writes this on every uninstall
--remove_file $MYSQL_TMP_DIR/vsql_config_vars_test.marker

--echo # The extensions are uninstalled
SELECT extension_name FROM INFORMATION_SCHEMA.EXTENSIONS ORDER BY 1;

--echo # Their global variables are still registered and still readable
SELECT @@global.vsql_config_vars_test.label;
SELECT @@global.vsql_config_vars_test.mode;
SELECT @@global.vsql_config_vars_test.max_items;
--echo # An enum SET validates against the kept list of allowed values
SET GLOBAL vsql_config_vars_test.mode = 'activate';
SELECT @@global.vsql_config_vars_test.mode;
SET GLOBAL vsql_config_vars_test.max_items = 7;
SELECT @@global.vsql_config_vars_test.max_items;
--echo # DEFAULT reads the string default the library holds
SET GLOBAL vsql_config_vars_test.label = DEFAULT;
SELECT @@global.vsql_config_vars_test.label;

--echo # The session variables work in the session that uninstalled them
SELECT @@global.vsql_session_var_test.session_str_var;
SELECT @@session.vsql_session_var_test.session_str_var;
SET GLOBAL vsql_session_var_test.session_str_var = DEFAULT;
SET SESSION vsql_session_var_test.session_str_var = DEFAULT;
SET GLOBAL vsql_session_var_test.session_int_var = DEFAULT;
SELECT @@global.vsql_session_var_test.session_str_var;
SELECT @@session.vsql_session_var_test.session_str_var;
SELECT @@global.vsql_session_var_test.session_int_var;

disconnect con_uninstall;
connection default;

--echo # A new session copies the session variables' defaults
connect (con_new,localhost,root);
SELECT @@session.vsql_session_var_test.session_str_var;
SELECT @@session.vsql_session_var_test.session_int_var;
SET SESSION vsql_session_var_test.session_str_var = DEFAULT;
SELECT @@session.vsql_session_var_test.session_str_var;
disconnect con_new;
connection default;

--echo # The status variables are still listed with their counts
SHOW GLOBAL STATUS LIKE 'vsql_usage_counter.%';
SELECT * FROM performance_schema.global_status
  WHERE VARIABLE_NAME LIKE 'vsql_usage_counter.%' ORDER BY VARIABLE_NAME;
--disable_result_log
SHOW GLOBAL STATUS;
--enable_result_log

--echo # Reinstalling while the variables still cannot be unregistered fails
SET SESSION debug = '+d,villagesql_cannot_unregister_vars';
--error ER_VILLAGESQL_GENERIC_ERROR
INSTALL EXTENSION vsql_config_vars_test;
--error ER_VILLAGESQL_GENERIC_ERROR
INSTALL EXTENSION vsql_session_var_test;
--error ER_VILLAGESQL_GENERIC_ERROR
INSTALL EXTENSION vsql_usage_counter;
SET SESSION debug = '-d,villagesql_cannot_unregister_vars';
SELECT extension_name FROM INFORMATION_SCHEMA.EXTENSIONS ORDER BY 1;
SELECT @@global.vsql_config_vars_test.max_items;
SELECT @@global.vsql_session_var_test.session_int_var;
SHOW GLOBAL STATUS LIKE 'vsql_usage_counter.%';

--echo # Once they can be, INSTALL releases them and registers the new ones
INSTALL EXTENSION vsql_config_vars_test;
INSTALL EXTENSION vsql_session_var_test;
INSTALL EXTENSION vsql_usage_counter;
SELECT @@global.vsql_config_vars_test.max_items;
SELECT @@global.vsql_config_vars_test.mode;
SELECT @@global.vsql_session_var_test.session_int_var;
SHOW GLOBAL STATUS LIKE 'vsql_usage_counter.%';
--echo # on_change did not run for the SET after the uninstall: the last mode it
--echo # saw is still 2 (sync), not 0 (activate)
SELECT vsql_config_vars_test.last_mode_change();
UNINSTALL EXTENSION vsql_config_vars_test;
UNINSTALL EXTENSION vsql_session_var_test;
UNINSTALL EXTENSION vsql_usage_counter;
--remove_file $MYSQL_TMP_DIR/vsql_config_vars_test.marker
--echo # Nothing is left registered
SHOW GLOBAL STATUS LIKE 'vsql_usage_counter.%';
--error ER_UNKNOWN_SYSTEM_VARIABLE
SELECT @@global.vsql_config_vars_test.label;

--echo # A restart releases the libraries. Nothing reloads them.
--source include/wait_until_count_sessions.inc
--source include/restart_mysqld.inc
--error ER_UNKNOWN_SYSTEM_VARIABLE
SELECT @@global.vsql_config_vars_test.label;
--error ER_UNKNOWN_SYSTEM_VARIABLE
SELECT @@global.vsql_session_var_test.session_str_var;
SHOW GLOBAL STATUS LIKE 'vsql_usage_counter.%';
