CREATE DATABASE root.ln
create timeseries root.ln.wf01.wt01.status with datatype=BOOLEAN,encoding=PLAIN
insert into root.ln.wf01.wt01(timestamp,status) values(1509465600000,true)
insert into root.ln.wf01.wt01(timestamp,status) values(1509465660000,true)
insert into root.ln.wf01.wt01(timestamp,status) values(1509465720000,false)
insert into root.ln.wf01.wt01(timestamp,status) values(1509465780000,false)
insert into root.ln.wf01.wt01(timestamp,status) values(1509465840000,false)
insert into root.ln.wf01.wt01(timestamp,status) values(1509465900000,false)
insert into root.ln.wf01.wt01(timestamp,status) values(1509465960000,false)
insert into root.ln.wf01.wt01(timestamp,status) values(1509466020000,false)
insert into root.ln.wf01.wt01(timestamp,status) values(1509466080000,false)
insert into root.ln.wf01.wt01(timestamp,status) values(1509466140000,false)
create timeseries root.ln.wf01.wt01.temperature with datatype=FLOAT,encoding=RLE
insert into root.ln.wf01.wt01(timestamp,temperature) values(1509465600000,25.957603)
insert into root.ln.wf01.wt01(timestamp,temperature) values(1509465660000,24.359503)
insert into root.ln.wf01.wt01(timestamp,temperature) values(1509465720000,20.092794)
insert into root.ln.wf01.wt01(timestamp,temperature) values(1509465780000,20.182663)
insert into root.ln.wf01.wt01(timestamp,temperature) values(1509465840000,21.125198)
insert into root.ln.wf01.wt01(timestamp,temperature) values(1509465900000,22.720892)
insert into root.ln.wf01.wt01(timestamp,temperature) values(1509465960000,20.71)
insert into root.ln.wf01.wt01(timestamp,temperature) values(1509466020000,21.451046)
insert into root.ln.wf01.wt01(timestamp,temperature) values(1509466080000,22.57987)
insert into root.ln.wf01.wt01(timestamp,temperature) values(1509466140000,20.98177)
create timeseries root.ln.wf02.wt02.hardware with datatype=TEXT,encoding=PLAIN
insert into root.ln.wf02.wt02(timestamp,hardware) values(1509465600000,'v2')
insert into root.ln.wf02.wt02(timestamp,hardware) values(1509465660000,'v2')
insert into root.ln.wf02.wt02(timestamp,hardware) values(1509465720000,'v1')
insert into root.ln.wf02.wt02(timestamp,hardware) values(1509465780000,'v1')
insert into root.ln.wf02.wt02(timestamp,hardware) values(1509465840000,'v1')
insert into root.ln.wf02.wt02(timestamp,hardware) values(1509465900000,'v1')
insert into root.ln.wf02.wt02(timestamp,hardware) values(1509465960000,'v1')
insert into root.ln.wf02.wt02(timestamp,hardware) values(1509466020000,'v1')
insert into root.ln.wf02.wt02(timestamp,hardware) values(1509466080000,'v1')
insert into root.ln.wf02.wt02(timestamp,hardware) values(1509466140000,'v1')
create timeseries root.ln.wf02.wt02.status with datatype=BOOLEAN,encoding=PLAIN
insert into root.ln.wf02.wt02(timestamp,status) values(1509465600000,true)
insert into root.ln.wf02.wt02(timestamp,status) values(1509465660000,true)
insert into root.ln.wf02.wt02(timestamp,status) values(1509465720000,false)
insert into root.ln.wf02.wt02(timestamp,status) values(1509465780000,false)
insert into root.ln.wf02.wt02(timestamp,status) values(1509465840000,false)
insert into root.ln.wf02.wt02(timestamp,status) values(1509465900000,false)
insert into root.ln.wf02.wt02(timestamp,status) values(1509465960000,false)
insert into root.ln.wf02.wt02(timestamp,status) values(1509466020000,false)
insert into root.ln.wf02.wt02(timestamp,status) values(1509466080000,false)
insert into root.ln.wf02.wt02(timestamp,status) values(1509466140000,false)
CREATE DATABASE root.sgcc
create timeseries root.sgcc.wf03.wt01.status with datatype=BOOLEAN,encoding=PLAIN
insert into root.sgcc.wf03.wt01(timestamp,status) values(1509465600000,true)
insert into root.sgcc.wf03.wt01(timestamp,status) values(1509465660000,true)
insert into root.sgcc.wf03.wt01(timestamp,status) values(1509465720000,false)
insert into root.sgcc.wf03.wt01(timestamp,status) values(1509465780000,false)
insert into root.sgcc.wf03.wt01(timestamp,status) values(1509465840000,false)
insert into root.sgcc.wf03.wt01(timestamp,status) values(1509465900000,false)
insert into root.sgcc.wf03.wt01(timestamp,status) values(1509465960000,false)
insert into root.sgcc.wf03.wt01(timestamp,status) values(1509466020000,false)
insert into root.sgcc.wf03.wt01(timestamp,status) values(1509466080000,false)
insert into root.sgcc.wf03.wt01(timestamp,status) values(1509466140000,false)
create timeseries root.sgcc.wf03.wt01.temperature with datatype=FLOAT,encoding=RLE
insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509465600000,25.957603)
insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509465660000,24.359503)
insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509465720000,20.092794)
insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509465780000,20.182663)
insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509465840000,21.125198)
insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509465900000,22.720892)
insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509465960000,20.71)
insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509466020000,21.451046)
insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509466080000,22.57987)
insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509466140000,20.98177)
select * from root.ln.**,root.sgcc.** where time>10
select * from root.ln.**,root.sgcc.** where time>10 limit 5 offset 3
select * from root.ln.**,root.sgcc.** where time>10 limit 5 offset 3
select * from root.ln.**,root.sgcc.** where time in (1509465780000, 1509465840000, 1509465900000, 1509465960000, 1509466020000)
select * from root.ln.**,root.sgcc.** where time not in (1509465780000, 1509465840000, 1509465900000, 1509465960000, 1509466020000)
select * from root.ln.**,root.sgcc.** where root.ln.wf01.wt01.temperature in (20.18, 20.71, 22.58)
select hardware from root.ln.wf02.wt02 where hardware = 'v2'
select hardware from root.ln.wf02.wt02 where hardware = 'v2'
select hardware,status from root.ln.wf02.wt02 where hardware regexp '^[a-z][0-9]$' and time < 1509465780000
select hardware,status from root.ln.wf02.wt02 where hardware regexp 'v*'
select hardware,status from root.ln.wf02.wt02 where hardware regexp 's.'
select time from root.ln.wf01.wt01
select time, temperature from root.ln.wf01.wt01
select time from root.ln.wf01.wt01 where temperature > 1
select wt01.time, wt01.temperature from root.ln.wf01
