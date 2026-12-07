create database test_data_region_rf with(max_schema_region_group_num=2)
select database, max_schema_region_group_num, max_data_region_group_num from information_schema.databases where database = 'test_data_region_rf'
