USE test
CREATE DATABASE test
USE test
CREATE TABLE t1(device STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD, s3 FLOAT FIELD, s4 DOUBLE FIELD, s5 BOOLEAN FIELD, s6 TEXT FIELD)
USE test
select time, s1>=5, s1<=5, s1>5, s1<5, s1=5, s1!=5 from t1
USE test
select time, s2>=5, s2<=5, s2>5, s2<5, s2=5, s2!=5 from t1
USE test
select time, s3>=5, s3<=5, s3>5, s3<5, s3=5, s3!=5 from t1
USE test
select time, s4>=5, s4<=5, s4>5, s4<5, s4=5, s4!=5 from t1
USE test
select time, s5=true, s5!=true, s5=false, s5!=false from t1
USE test
select time, s1>=s2, s1<=s2, s1>s3, s1<s3, s1=s4, s1!=s4 from t1
USE test
select time, s2>=s3, s2<=s3, s2>s4, s2<s4, s2=s1, s2!=s1 from t1
USE test
select time, s3>=s4, s3<=s4, s3>s1, s3<s1, s3=s2, s3!=s2 from t1
USE test
select time, s4>=s1, s4<=s1, s4>s2, s4<s2, s4=s3, s4!=s3 from t1
USE test
select time, s1>=1 and s1<3, not(s1 < 2 or s1> 8), not(s2>3) from t1
USE test
select time, ( s1 + 1 ) * 2 - 4 < ( s3 * 3 - 6) / 2 and ( s1 + 5 ) * 2 > s2 * 3 + 4 from t1
