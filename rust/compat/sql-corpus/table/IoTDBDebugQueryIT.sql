CREATE DATABASE test_db
USE test_db
create table table1(device string tag, value int32 field)
insert into table1(time,device,value) values(2020-01-01 00:00:01.000,'d1',1)
FLUSH
create timeseries root.test.departments.department_id TEXT
create timeseries root.test.departments.dep_name TEXT
insert into root.test.departments(time, department_id, dep_name) values(1, 'D001', '研发部')
FLUSH
