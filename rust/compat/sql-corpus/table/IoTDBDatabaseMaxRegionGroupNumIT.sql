create database test_create with(max_schema_region_group_num=3, max_data_region_group_num=4)
select database, max_schema_region_group_num, max_data_region_group_num from information_schema.databases where database = 'test_create'
create database test_create_schema with(max_schema_region_group_num=3)
select database, max_schema_region_group_num, max_data_region_group_num from information_schema.databases where database = 'test_create_schema'
create database test_create_data with(max_data_region_group_num=4)
select database, max_schema_region_group_num, max_data_region_group_num from information_schema.databases where database = 'test_create_data'
create database test_alter
alter database test_alter set properties max_schema_region_group_num=3, max_data_region_group_num=4
show databases details
create database test_deprecated with(schema_region_group_num=4, data_region_group_num=5)
create database test_decrease_data with(max_data_region_group_num=8)
alter database test_decrease_data set properties max_data_region_group_num=16
alter database test_decrease_data set properties max_data_region_group_num=12
select database, max_data_region_group_num from information_schema.databases where database = 'test_decrease_data'
create database test_decrease_schema with(max_schema_region_group_num=4)
alter database test_decrease_schema set properties max_schema_region_group_num=5
alter database test_decrease_schema set properties max_schema_region_group_num=3
select database, max_schema_region_group_num from information_schema.databases where database = 'test_decrease_schema'
create database test_partition
use test_partition
create table table1(device string tag, s1 int32 field)
select count(*) from table1
