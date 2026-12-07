create database root.sg
create timeseries root.sg.wf01.GPS.status0 with datatype=BOOLEAN,encoding=PLAIN
insert into root.sg.wf01.GPS (time, status0) values (0, 1)
select status0 from root.sg.**
