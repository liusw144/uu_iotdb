create timeseries root.ln.wf01.wt01.temperature with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags(tag1=v1, tag2=v2) attributes(attr1=v1, attr2=v2)
create timeseries root.ln.wf01.wt01.status with datatype=BOOLEAN, encoding=RLE, compression=SNAPPY
insert into root.ln.wf01.wt01(time, temperature, status) values (10000, 1, false)
create timeSeries root.ln.wf01.wt01.boolean boolean
create timeSeries root.ln.wf01.wt01.date date
create timeSeries root.ln.wf01.wt01.text text
create timeSeries root.ln.wf01.wt01.string string
create timeSeries root.ln.wf01.wt01.blob blob
insert into root.ln.wf01.wt01(time, boolean, date, text, string, blob) values (20000, false, '2000-12-13', 'abc', 'def', X'f103')
flush
insert into root.ln.wf01.wt01(time, temperature, status) values (20000, 2, true)
insert into root.ln.wf01.wt01(time, temperature, status) values (30000, 3, false)
insert into root.ln.wf01.wt01(time, temperature, status) values (40000, 4, true)
insert into root.ln.wf01.wt01(time, temperature, status) values (50000, 5, false)
insert into root.ln.wf01.wt01(time, temperature, status) values (60000, 6, true)
insert into root.ln.wf01.wt01(time, temperature, status) values (70000, 7, false)
insert into root.ln.wf01.wt01(time, temperature, status) values (80000, 8, true)
insert into root.ln.wf01.wt01(time, temperature, status) values (90000, 9, false)
insert into root.ln.wf01.wt01(time, temperature, status) values (100000, 10, true)
insert into root.ln.wf01.wt01(time, temperature, status) values (110000, 11, false)
insert into root.ln.wf01.wt01(time, temperature, status) values (120000, 12, false)
flush
select count(*) from root.testdb.** group by level=1
select count(Avg1) from root.testdb.wf01.wt01.temperature
select count(cE) from root.testdb.wf01.wt01.temperature
