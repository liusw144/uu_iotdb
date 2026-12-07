DELETE DATABASE root.sg
DELETE DATABASE root.sg.**
select s1, s2 from root.sg.d1 where time = 1
select s1, s2 from root.sg.d1 where time = 1
select count(s1) from root.sg.d2
select count(s1) from root.sg.d2
select s1 from root.sg.d3
select s1 from root.sg.d3
select intVal, floatVal, boolVal, textVal from root.sg.d4 where time = 1
select intVal, floatVal, boolVal, textVal from root.sg.d4 where time = 1
select temp from root.sg.device1 where time = 1
select temp from root.sg.device2 where time = 1
select temp from root.sg.device3 where time = 1
select temp from root.sg.device1 where time = 1
select temp from root.sg.device2 where time = 1
select temp from root.sg.device3 where time = 1
select temperature, humidity from root.sg.d5
select temperature, humidity from root.sg.d5
select valid from root.sg.invalid where time = 2
show timeseries root.sg.invalid.**
