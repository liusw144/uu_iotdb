CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s2 with datatype=INT64,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s3 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s4 with datatype=DOUBLE,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s5 with datatype=BOOLEAN,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s6 with datatype=TEXT,encoding=PLAIN
select s1>=5, s1<=5, s1>5, s1<5, s1==5, s1!=5 from root.sg.d1
select s2>=5, s2<=5, s2>5, s2<5, s2==5, s2!=5 from root.sg.d1
select s3>=5, s3<=5, s3>5, s3<5, s3==5, s3!=5 from root.sg.d1
select s4>=5, s4<=5, s4>5, s4<5, s4==5, s4!=5 from root.sg.d1
select s5==true, s5!=true, s5==false, s5!=false from root.sg.d1
select s1>=s2, s1<=s2, s1>s3, s1<s3, s1==s4, s1!=s4 from root.sg.d1
select s2>=s3, s2<=s3, s2>s4, s2<s4, s2==s1, s2!=s1 from root.sg.d1
select s3>=s4, s3<=s4, s3>s1, s3<s1, s3==s2, s3!=s2 from root.sg.d1
select s4>=s1, s4<=s1, s4>s2, s4<s2, s4==s3, s4!=s3 from root.sg.d1
select s1>=1 && s1<3, !(s1 < 2 || s1> 8), !(s2>3) from root.sg.d1
select ( s1 + 1 ) * 2 - 4 < ( s3 * 3 - 6) / 2 && ( s1 + 5 ) * 2 > s2 * 3 + 4 from root.sg.d1
