CREATE DATABASE test
USE test
CREATE TABLE wf(device STRING TAG, status BOOLEAN FIELD, temperature FLOAT FIELD, hardware TEXT FIELD)
insert into wf(time,device,status) values(1509465600000,'wt01',true)
insert into wf(time,device,status) values(1509465660000,'wt01',true)
insert into wf(time,device,status) values(1509465720000,'wt01',false)
insert into wf(time,device,status) values(1509465780000,'wt01',false)
insert into wf(time,device,status) values(1509465840000,'wt01',false)
insert into wf(time,device,status) values(1509465900000,'wt01',false)
insert into wf(time,device,status) values(1509465960000,'wt01',false)
insert into wf(time,device,status) values(1509466020000,'wt01',false)
insert into wf(time,device,status) values(1509466080000,'wt01',false)
insert into wf(time,device,status) values(1509466140000,'wt01',false)
insert into wf(time,device,temperature) values(1509465600000,'wt01',25.957603)
insert into wf(time,device,temperature) values(1509465660000,'wt01',24.359503)
insert into wf(time,device,temperature) values(1509465720000,'wt01',20.092794)
insert into wf(time,device,temperature) values(1509465780000,'wt01',20.182663)
insert into wf(time,device,temperature) values(1509465840000,'wt01',21.125198)
insert into wf(time,device,temperature) values(1509465900000,'wt01',22.720892)
insert into wf(time,device,temperature) values(1509465960000,'wt01',20.71)
insert into wf(time,device,temperature) values(1509466020000,'wt01',21.451046)
insert into wf(time,device,temperature) values(1509466080000,'wt01',22.57987)
insert into wf(time,device,temperature) values(1509466140000,'wt01',20.98177)
insert into wf(time,device,hardware) values(1509465600000,'wt02','v2')
insert into wf(time,device,hardware) values(1509465660000,'wt02','v2')
insert into wf(time,device,hardware) values(1509465720000,'wt02','v1')
insert into wf(time,device,hardware) values(1509465780000,'wt02','v1')
insert into wf(time,device,hardware) values(1509465840000,'wt02','v1')
insert into wf(time,device,hardware) values(1509465900000,'wt02','v1')
insert into wf(time,device,hardware) values(1509465960000,'wt02','v1')
insert into wf(time,device,hardware) values(1509466020000,'wt02','v1')
insert into wf(time,device,hardware) values(1509466080000,'wt02','v1')
insert into wf(time,device,hardware) values(1509466140000,'wt02','v1')
insert into wf(time,device,status) values(1509465600000,'wt02',true)
insert into wf(time,device,status) values(1509465660000,'wt02',true)
insert into wf(time,device,status) values(1509465720000,'wt02',false)
insert into wf(time,device,status) values(1509465780000,'wt02',false)
insert into wf(time,device,status) values(1509465840000,'wt02',false)
insert into wf(time,device,status) values(1509465900000,'wt02',false)
insert into wf(time,device,status) values(1509465960000,'wt02',false)
insert into wf(time,device,status) values(1509466020000,'wt02',false)
insert into wf(time,device,status) values(1509466080000,'wt02',false)
insert into wf(time,device,status) values(1509466140000,'wt02',false)
insert into wf(time,device,status) values(1509465600000,'wt03',true)
insert into wf(time,device,status) values(1509465660000,'wt03',true)
insert into wf(time,device,status) values(1509465720000,'wt03',false)
insert into wf(time,device,status) values(1509465780000,'wt03',false)
insert into wf(time,device,status) values(1509465840000,'wt03',false)
insert into wf(time,device,status) values(1509465900000,'wt03',false)
insert into wf(time,device,status) values(1509465960000,'wt03',false)
insert into wf(time,device,status) values(1509466020000,'wt03',false)
insert into wf(time,device,status) values(1509466080000,'wt03',false)
insert into wf(time,device,status) values(1509466140000,'wt03',false)
insert into wf(time,device,temperature) values(1509465600000,'wt03',25.957603)
insert into wf(time,device,temperature) values(1509465660000,'wt03',24.359503)
insert into wf(time,device,temperature) values(1509465720000,'wt03',20.092794)
insert into wf(time,device,temperature) values(1509465780000,'wt03',20.182663)
insert into wf(time,device,temperature) values(1509465840000,'wt03',21.125198)
insert into wf(time,device,temperature) values(1509465900000,'wt03',22.720892)
insert into wf(time,device,temperature) values(1509465960000,'wt03',20.71)
insert into wf(time,device,temperature) values(1509466020000,'wt03',21.451046)
insert into wf(time,device,temperature) values(1509466080000,'wt03',22.57987)
insert into wf(time,device,temperature) values(1509466140000,'wt03',20.98177)
USE test
select * from wf where time>1509466080000 order by device desc
USE test
select * from wf where time>1509466080000 order by device desc offset 1 limit 2
USE test
select * from wf where time in(1509465780000) order by device desc
select * from wf where time in(1509465780000) order by device desc
USE test
select * from wf where hardware='v2'
select * from wf where hardware>'v1'
USE test
select hardware,status from wf where hardware regexp '^[a-z][0-9]$' and time < 1509465780000
select hardware,status from wf where hardware regexp 'v*'
USE test
select hardware,status from wf where hardware regexp 's.'
