create timeseries root.sg.d1.s1 WITH DATATYPE=INT64
create timeseries root.sg.d1.s1_max WITH DATATYPE=INT64
INSERT INTO root.sg.d1(time, s1) VALUES (0,0)
DROP CQ cq1
select s1_max from root.sg.d1
DROP CQ cq1
create timeseries root.sg.d2.s1 WITH DATATYPE=INT64
create timeseries root.sg.d2.s1_max WITH DATATYPE=INT64
INSERT INTO root.sg.d2(time, s1) VALUES (0,0)
DROP CQ cq2
select s1_max from root.sg.d2
DROP CQ cq2
create timeseries root.sg.d3.s1 WITH DATATYPE=INT64
create timeseries root.sg.d3.s1_max WITH DATATYPE=INT64
INSERT INTO root.sg.d3(time, s1) VALUES (0,0)
DROP CQ cq3
DROP CQ cq3
create timeseries root.sg.d4.s1 WITH DATATYPE=INT64
create timeseries root.sg.d4.s1_max WITH DATATYPE=INT64
INSERT INTO root.sg.d4(time, s1) VALUES (0,0)
DROP CQ cq4
select s1_max from root.sg.d4
DROP CQ cq4
create timeseries root.sg.d5.s1 WITH DATATYPE=INT64
create timeseries root.sg.d5.precalculated_s1 WITH DATATYPE=DOUBLE
INSERT INTO root.sg.d5(time, s1) VALUES (0,0)
DROP CQ cq5
DROP CQ cq5
