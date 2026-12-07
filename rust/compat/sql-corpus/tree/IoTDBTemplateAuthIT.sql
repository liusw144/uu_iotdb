create device template t1 (temperature1 FLOAT, status1 BOOLEAN)
create device template t2 (temperature2 FLOAT, status2 BOOLEAN)
create device template t3 (temperature3 FLOAT, status3 BOOLEAN)
create user tytyty1 'tytytytytytytyty'
create user tytyty2 'tytytytytytytyty'
create user tytyty3 'tytytytytytytyty'
create device template t4 (temperature4 FLOAT, status4 BOOLEAN)
create database root.__audit
delete database root.__audit
set device template t1 to root.__audit
show device templates
show device templates
create database root.sg1
create database root.sg2
create database root.sg3
set device template t1 to root.sg1.d1
set device template t2 to root.sg2
set device template t1 to root.sg3
set device template t1 to root.sg3
create timeseries using device template on root.sg1.d1
create timeseries using device template on root.sg3
show device templates
grant read_schema on root.sg1.d2.** to user tytyty1
show device templates
grant read_schema on root.sg1.d1.** to user tytyty1
show device templates
grant read_schema on root.sg1.** to user tytyty2
show device templates
grant read_schema on root.** to user tytyty3
show device templates
show nodes in device template t1
show nodes in device template t1
show nodes in device template t1
show nodes in device template t1
show nodes in device template t2
show nodes in device template t2
show nodes in device template t2
show nodes in device template t2
show nodes in device template t3
show nodes in device template t3
show nodes in device template t3
show nodes in device template t3
show paths set device template t1
show paths set device template t1
show paths set device template t1
show paths set device template t1
show paths set device template t2
show paths set device template t2
show paths set device template t2
show paths set device template t2
show paths set device template t3
show paths set device template t3
show paths set device template t3
show paths set device template t3
show paths using device template t1
show paths using device template t1
show paths using device template t1
show paths using device template t1
alter device template t1 add (speed FLOAT)
grant SYSTEM on root.** to user tytyty1
alter device template t1 add (speed FLOAT)
show device templates
show nodes in device template t1
show nodes in device template t2
show nodes in device template t3
show paths set device template t1
show paths set device template t2
show paths set device template t3
show paths using device template t1
