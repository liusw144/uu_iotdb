set configuration "enable_seq_space_compaction"="false"
set configuration "enable_unseq_space_compaction"="false" on 0
set configuration "enable_cross_space_compaction"="false" on 1
set configuration "enable_topology_probing"="true"
set configuration "topology_probing_base_interval_in_ms"="3000"
set configuration "topology_probing_timeout_ratio"="0.4"
set configuration "heartbeat_interval_in_ms"="500"
set configuration "heartbeat_interval_in_ms"="1000"
set configuration "heartbeat_interval_in_ms"="500"
set configuration "heartbeat_interval_in_ms"="-1"
set configuration "heartbeat_interval_in_ms"="1000"
set configuration "region_migration_file_remove_speed_limit_bytes_per_second"="1073741824"
set configuration "region_migration_file_remove_speed_limit_bytes_per_second"="214748364800"
set configuration "continuous_query_min_every_interval_in_ms"="50"
CREATE CQ hot_reload_cq RESAMPLE EVERY 50ms BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(30m) END
DROP CQ hot_reload_cq
set configuration "continuous_query_min_every_interval_in_ms"="1000"
set configuration "schema_region_group_extension_policy"="CUSTOM"
set configuration "data_region_group_extension_policy"="CUSTOM"
set configuration "default_schema_region_group_num_per_database"="2"
set configuration "default_data_region_group_num_per_database"="3"
set configuration "schema_region_per_data_node"="2.0"
set configuration "data_region_per_data_node"="2.0"
set configuration "schema_region_per_data_node"="1.9"
set configuration "data_region_per_data_node"="1.9"
CREATE DATABASE root.hot_reload_region
INSERT INTO root.hot_reload_region.d(timestamp, s1) VALUES (1, 1)
DELETE DATABASE root.hot_reload_region
set configuration "schema_region_group_extension_policy"="AUTO"
set configuration "data_region_group_extension_policy"="AUTO"
set configuration "default_schema_region_group_num_per_database"="1"
set configuration "default_data_region_group_num_per_database"="2"
set configuration "schema_region_per_data_node"="1"
set configuration "data_region_per_data_node"="0"
set configuration "read_consistency_level"="weak"
set configuration "read_consistency_level"="strong"
set configuration "cluster_name"="xx"
show variables
set configuration "cluster_name"="yy" on 1
set configuration "read_consistency_level"="weak" on 0
show variables
show regions of database root.hot_reload_region
set configuration "default_database_level"="3"
INSERT INTO root.a.b.c.d1(timestamp, s1) VALUES (1, 1)
show databases root.a.**
INSERT INTO root.fail(timestamp, s1) VALUES (1, 1)
set configuration "default_database_level"="-1"
INSERT INTO root.a.b.c.d1(timestamp, s1) VALUES (1, 1)
show databases root.a
CREATE TIMESERIES root.db1.s3 WITH datatype=INT32
