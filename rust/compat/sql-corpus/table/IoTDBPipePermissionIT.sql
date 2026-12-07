create user `thulab` 'StrngPsWd@623451'
create pipe a2b with source ('capture.tree'='true') with sink ('user'='thulab', 'sink'='write-back-sink')
create pipe a2b ('user'='thulab', 'password'='hack', 'sink'='write-back-sink')
create pipe a2b with source ('database'='test1') with processor('processor'='rename-database-processor', 'processor.new-db-name'='test') with sink ('sink'='write-back-sink')
Create pipe without user shall succeed if use the current session
alter pipe a2b modify sink ('username'='thulab')
Alter pipe shall fail if only user is specified
alter pipe a2b modify sink ('sink.username'='thulab', 'sink.password'='StrngPsWd@623451')
Alter pipe shall not fail if user and password are specified
flush
grant INSERT on test.test1 to user thulab
drop database test1
alter pipe a2b modify sink ('skipif'='')
grant INSERT on any to user thulab
create pipe a2c with source ('database'='test1') with processor('processor'='rename-database-processor', 'processor.new-db-name'='test') with sink ('sink'='write-back-sink')
Create pipe without user shall succeed if use the current session
show pipes
show create pipe a2b
Create Pipe
Create Pipe
CREATE DATABASE root.test_sink
CREATE ALIGNED TIMESERIES root.test_sink.d1(s_int INT32,s_long INT64,s_float float,s_double double)
INSERT INTO root.test_sink.d1(time,s_int,s_long,s_float,s_double) VALUES (2025-01-01 03:50:14,1,1,1,1),(2025-01-01 03:50:30,12,14,16.24,18.5),(2025-01-01 03:51:45,22,24,26.24,28.5),(2025-01-01 03:51:59,32,34,36.46,38.6),(2025-01-01 03:52:00,10,14,16.46,18.6)
CREATE USER user_new 'paSs1234@56789'
GRANT write ON root.** TO USER user_new
create pipe user_sink_pipe with source ('pattern'='root.test_sink.d1') with processor ('processor'='aggregate-processor', 'output.database'='root.user_sink_db', 'operators'='avg') with sink ('sink'='write-back-sink','user'='user_new','password'='paSs1234@56789')
show pipe user_sink_pipe
create user thulab 'StrngPsWd@623451@123456'
grant INSERT on test.test1 to user thulab
create pipe a2b with source ('database'='test1', 'table'='test1') with processor('processor'='rename-database-processor', 'processor.new-db-name'='test') with sink ('sink'='write-back-sink', 'username'='thulab', 'password'='StrngPsWd@623451@123456')
Create pipe without user shall succeed if use the current session
CREATE USER user_source 'paSs1234@56789'
CREATE USER user_sink 'paSs1234@56789'
CREATE DATABASE test_pipe_authentication
create pipe root_pipe with source ('forwarding-pipe-requests'='false', 'database-name'='test_pipe_authentication', 'table-name'='table_0') with processor ('processor'='rename-database-processor', 'new-db-name'='pipe_newDB1') with sink ('sink'='write-back-sink')
create pipe source_pipe with source ('forwarding-pipe-requests'='false', 'database-name'='test_pipe_authentication', 'table-name'='table_0', 'user'='user_source', 'password'='paSs1234@56789') with processor ('processor'='rename-database-processor', 'new-db-name'='pipe_newDB2') with sink ('sink'='write-back-sink')
create pipe sink_pipe with source ('forwarding-pipe-requests'='false', 'database-name'='test_pipe_authentication', 'table-name'='table_0') with processor ('processor'='rename-database-processor', 'new-db-name'='pipe_newDB3') with sink ('sink'='write-back-sink', 'user'='user_sink', 'password'='paSs1234@56789')
create pipe source_sink_pipe with source ('forwarding-pipe-requests'='false', 'database-name'='test_pipe_authentication', 'table-name'='table_0', 'user'='user_source', 'password'='paSs1234@56789') with processor ('processor'='rename-database-processor', 'new-db-name'='pipe_newDB4') with sink ('sink'='write-back-sink', 'user'='user_sink', 'password'='paSs1234@56789')
SHOW PIPES
