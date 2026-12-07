CREATE DATABASE root.t1
CREATE TIMESERIES root.t1.wf01.wt01.status WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.t1.wf01.wt01.temperature WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.t1.wf01.wt02.status WITH DATATYPE=TEXT, ENCODING=PLAIN
insert into root.t1.wf01.wt01 (time,status,temperature) values (1509465600000,'1',12.1)
insert into root.t1.wf01.wt01 (time,status,temperature) values (1509465660000,'14',13.1)
insert into root.t1.wf01.wt01 (time,status,temperature) values (1509465720000,'616',5.5)
insert into root.t1.wf01.wt01 (time,status,temperature) values (1509465780000,'626',8.1)
insert into root.t1.wf01.wt01 (time,status,temperature) values (1509465840000,'6116',4.3)
insert into root.t1.wf01.wt01 (time,status,temperature) values (1509465900000,'6%16',10.3)
insert into root.t1.wf01.wt01 (time,status,temperature) values (1509465960000,'8[sS]*',11.3)
insert into root.t1.wf01.wt01 (time,status,temperature) values (1509466020000,'%123',18.3)
insert into root.t1.wf01.wt01 (time,status,temperature) values (1509466080000,'123%',18.3)
insert into root.t1.wf01.wt01 (time,status,temperature) values (1509466090000,'\\\\',10.3)
insert into root.t1.wf01.wt02 (time,status) values (1509465600000,'14')
select status from root.t1.wf01.wt01 where status not like '1'
select status from root.t1.wf01.wt01 where status like '%'
select status from root.t1.wf01.wt01 where status like '1%'
select status from root.t1.wf01.wt01 where status like '%1%'
select status from root.t1.wf01.wt01 where status like '6%6'
select status from root.t1.wf01.wt01 where status like '1_'
select status from root.t1.wf01.wt01 where status like '6_1%'
select status from root.t1.wf01.wt01 where status like '6\%%' escape '\'
select status from root.t1.wf01.wt01 where status like '\%%' escape '\'
select status from root.t1.wf01.wt01 where status like '%\%' escape '\'
select status from root.t1.wf01.wt01 where status like '%\\\\%'
select * from root.t1.wf01.wt01 where temperature like '1'
select status from root.t1.wf01.wt0* where status like '14%' align by device
select status from root.t1.wf01.wt0* where status regexp '^1.*' align by device
