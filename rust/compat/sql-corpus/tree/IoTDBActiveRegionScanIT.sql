create aligned timeseries root.sg.aligned.d1(s1 INT32 encoding=RLE, s2 INT32 encoding=Gorilla compression=SNAPPY)
create aligned timeseries root.sg.aligned.d2(s3 BOOLEAN, s4 TEXT)
create timeseries root.sg.unaligned.d2.s1 WITH DATATYPE=INT64, encoding=RLE
create timeseries root.sg.unaligned.d2.s2 WITH DATATYPE=INT32, encoding=Gorilla
create timeseries root.sg.unaligned.d3.s4 WITH DATATYPE=INT32, encoding=Gorilla
insert into root.sg.aligned.d1(time, s1, s2) aligned values(1, 1, 2)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(2, 2, 3)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(3, 3, 4)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(5, 5, 6)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(6, 6, 7)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(7, 7, 8)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(8, null, 9)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(9, 9, 10)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(10, 10, 11)
flush
insert into root.sg.aligned.d2(time, s3, s4) aligned values(5, FALSE, 'aligned_test1')
insert into root.sg.aligned.d2(time, s3, s4) aligned values(6, TRUE, 'aligned_test2')
insert into root.sg.aligned.d2(time, s3, s4) aligned values(7, TRUE, 'aligned_test3')
insert into root.sg.aligned.d2(time, s3, s4) aligned values(8, null, 'aligned_test4')
insert into root.sg.aligned.d2(time, s3, s4) aligned values(9, TRUE, 'aligned_test5')
insert into root.sg.aligned.d2(time, s3, s4) aligned values(10, TRUE, 'aligned_test6')
insert into root.sg.aligned.d2(time, s3, s4) aligned values(12, TRUE, 'aligned_test8')
insert into root.sg.aligned.d2(time, s3, s4) aligned values(13, TRUE, null)
insert into root.sg.aligned.d2(time, s3, s4) aligned values(14, TRUE, 'aligned_test10')
insert into root.sg.aligned.d1(time, s1, s2) aligned values(11, 11, 12)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(12, 12, 13)
insert into root.sg.unaligned.d2(time, s1) values(1, 1)
insert into root.sg.unaligned.d2(time, s1) values(2, 2)
insert into root.sg.unaligned.d2(time, s1) values(3, 3)
insert into root.sg.unaligned.d2(time, s1) values(4, 4)
insert into root.sg.unaligned.d2(time, s1) values(5, 5)
insert into root.sg.unaligned.d2(time, s1) values(7, null)
insert into root.sg.unaligned.d2(time, s1) values(8, 8)
flush
insert into root.sg.aligned.d1(time, s1, s2) aligned values(20, 1, 2)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(22, 2, 3)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(23, 3, 4)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(25, 5, 6)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(26, 6, 7)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(27, 7, 8)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(28, null, 9)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(29, 9, 10)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(30, 10, 11)
insert into root.sg.unaligned.d2(time, s2) values(22, 1)
insert into root.sg.unaligned.d2(time, s2) values(24, 2)
insert into root.sg.unaligned.d3(time, s4) values(22, 1)
insert into root.sg.unaligned.d3(time, s4) values(23, 2)
insert into root.sg.unaligned.d3(time, s4) values(24, 3)
insert into root.sg.unaligned.d3(time, s4) values(25, 4)
insert into root.sg.unaligned.d3(time, s4) values(26, 5)
flush
insert into root.sg.aligned.d2(time, s3, s4) aligned values(40, TRUE, 'aligned_test1')
insert into root.sg.aligned.d2(time, s3, s4) aligned values(42, TRUE, 'aligned_test2')
insert into root.sg.aligned.d2(time, s3, s4) aligned values(41, TRUE, 'aligned_test3')
insert into root.sg.aligned.d2(time, s3, s4) aligned values(43, TRUE, 'aligned_test4')
insert into root.sg.aligned.d2(time, s3, s4) aligned values(44, TRUE, 'aligned_test5')
insert into root.sg.aligned.d1(time, s1, s2) aligned values(40, 1, 2)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(42, 2, 3)
insert into root.sg.aligned.d1(time, s1, s2) aligned values(44, 3, 4)
insert into root.sg.unaligned.d2(time, s1) values(40, 1)
insert into root.sg.unaligned.d2(time, s1) values(41, 2)
insert into root.sg.unaligned.d2(time, s1) values(42, 3)
insert into root.sg.unaligned.d2(time, s1) values(43, 4)
insert into root.sg.unaligned.d2(time, s1) values(44, 5)
insert into root.sg.unaligned.d2(time, s1) values(45, 6)
insert into root.sg.unaligned.d2(time, s2) values(40, 1)
insert into root.sg.unaligned.d2(time, s2) values(41, 2)
insert into root.sg.unaligned.d2(time, s2) values(42, 3)
insert into root.sg.unaligned.d2(time, s2) values(43, 4)
insert into root.sg.unaligned.d3(time, s4) values(40, 1)
insert into root.sg.unaligned.d3(time, s4) values(41, 2)
insert into root.sg.unaligned.d3(time, s4) values(42, 3)
show devices where time = 4
count devices where time = 4
show devices where time >= 6 and time <=10
count devices where time >= 6 and time <=10
show devices where time >= 6 and time <=30
count devices where time >= 6 and time <=30
show devices where time >= 25 and time <= 28
count devices where time >= 25 and time <= 28
show devices where time >= 40 and time <= 44
count devices where time >= 40 and time <= 44
show devices where time >= 43 and time < 44
show devices root.sg.** where time > 45
show devices root.sg.** where time > 44 or time < 4
show devices where time = 8
show devices where time < 50
show devices root.empty where time < 50
count devices root.empty where time < 50
show timeseries root.empty where time < 50
count timeseries root.empty where time < 50
show timeseries where time = 4
show timeseries where time >= 6 and time <=10
show timeseries where time >= 6 and time <=30
show timeseries where time >= 25 and time <= 28
show timeseries where time >= 40 and time <= 44
count timeseries where time >= 40 and time <= 44
show timeseries where time >= 43 and time < 44
count timeseries where time >= 43 and time < 44
show timeseries root.sg.** where time > 45
count timeseries root.sg.** where time > 45
show timeseries root.sg.** where time > 44 or time < 4
count timeseries root.sg.** where time > 44 or time < 4
show timeseries where time = 8
count timeseries where time = 8
show timeseries where time < 50
count timeseries where time < 50
