create timeSeries root.ln.wf01.wt01.status with datatype=BOOLEAN,encoding=PLAIN
ALTER timeSeries root.ln.wf01.wt01.status ADD TAGS tag3=v3
ALTER timeSeries root.ln.wf01.wt01.status ADD ATTRIBUTES attr4=v4
show timeseries root.ln.**
ALTER timeSeries root.** set STORAGE_PROPERTIES compressor=ZSTD
insert into root.ln.wf01.wt01(time, status) values(now(), false)
flush
show timeseries root.ln.**
select * from root.ln.**
create timeseries root.ln.wf01.wt01.status with datatype=BOOLEAN,encoding=PLAIN
ALTER timeseries root.ln.wf01.wt01.status ADD TAGS tag3=v3
ALTER timeseries root.ln.wf01.wt01.status ADD ATTRIBUTES attr4=v4
create timeseries root.ln.wf02.wt01.status with datatype=BOOLEAN,encoding=PLAIN
ALTER timeseries root.ln.wf02.wt01.status ADD TAGS tag3=v3
ALTER timeseries root.ln.wf02.wt01.status ADD ATTRIBUTES attr4=v4
create timeseries root.ln.wf03.wt01.status with datatype=BOOLEAN,encoding=PLAIN
ALTER timeseries root.ln.wf03.wt01.status ADD TAGS tag3=v3
ALTER timeseries root.ln.wf03.wt01.status ADD ATTRIBUTES attr4=v4
show timeseries root.ln.**
insert into root.ln.wf01.wt01(time, status) values(now(), false)
flush
select * from root.ln.**
create timeseries root.ln.wf01.wt01.status with datatype=BOOLEAN,encoding=PLAIN
ALTER timeseries root.ln.wf01.wt01.status ADD TAGS tag3=v3
ALTER timeseries root.ln.wf01.wt01.status ADD ATTRIBUTES attr4=v4
create timeseries root.ln.wf02.wt01.status with datatype=BOOLEAN,encoding=PLAIN
ALTER timeseries root.ln.wf02.wt01.status ADD TAGS tag3=v3
ALTER timeseries root.ln.wf02.wt01.status ADD ATTRIBUTES attr4=v4
create timeseries root.ln.wf03.wt01.status with datatype=BOOLEAN,encoding=PLAIN
ALTER timeseries root.ln.wf03.wt01.status ADD TAGS tag3=v3
ALTER timeseries root.ln.wf03.wt01.status ADD ATTRIBUTES attr4=v4
show timeseries root.ln.**
insert into root.ln.wf01.wt01(time, status) values(now(), false)
flush
select * from root.ln.**
create user `ln_write_user` 'write_pwd123456'
list user
create user `ln_write_user` 'write_pwd123456'
grant system,security on root.** to USER ln_write_user with grant option
GRANT READ_DATA, WRITE_DATA ON root.** TO USER ln_write_user
LIST PRIVILEGES OF USER ln_write_user
create timeseries root.ln.wf01.wt01.status with datatype=BOOLEAN,encoding=PLAIN
insert into root.ln.wf01.wt01(time, status) values(0, true)
flush
create timeseries root.ln.wf01.wt01.status1 with datatype=BOOLEAN,encoding=PLAIN
insert into root.ln.wf01.wt01(time, status1) values(0, true)
flush
delete from root.**
select * from root.ln.**
