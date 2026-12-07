CREATE DATABASE root.db
CREATE TIMESERIES root.db.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.db.d1.s2 WITH DATATYPE=INT64, ENCODING=PLAIN
CREATE TIMESERIES root.db.d1.s3 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.db.d1.s4 WITH DATATYPE=FLOAT, ENCODING=PLAIN
CREATE TIMESERIES root.db.d1.s5 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.db.d1.s6 WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.db.d2.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.db.d2.s2 WITH DATATYPE=INT64, ENCODING=PLAIN
CREATE TIMESERIES root.db.d2.s4 WITH DATATYPE=FLOAT, ENCODING=PLAIN
CREATE TIMESERIES root.db.d2.s5 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(1, 1, 1, true, 1, 1, "1")
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(2, 2, 2, false, 2, 2, "2")
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(3, 3, 2, false, 3, 2, "2")
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(10000000000, 4, 1, true, 4, 1, "1")
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(10000000001, 5, 1, true, 5, 1, "1")
INSERT INTO root.db.d2(timestamp,s1,s2,s4,s5) values(1, 1, 2, 3, 4)
INSERT INTO root.db.d2(timestamp,s1,s2,s4,s5) values(2, 1, 2, 3, 4)
INSERT INTO root.db.d2(timestamp,s1,s2,s4,s5) values(10000000000, 1, 2, 3, 4)
INSERT INTO root.db.d2(timestamp,s1,s2,s4,s5) values(10000000001, 1, 2, 3, 4)
INSERT INTO root.db.d2(timestamp,s1,s2,s4,s5) values(10000000002, 1, 2, 3, 4)
flush
SELECT corr(s3, s1) FROM root.db.d1
SELECT corr(s6, s1) FROM root.db.d1
SELECT corr(s1) FROM root.db.d1
select corr(s1,s2),corr(s4,s5) from root.db.d1
select corr(s1,s2),corr(s4,s5) from root.db.d1 where time < 10
select corr(s1,s2),corr(s4,s5) from root.db.d1 align by device
select corr(s1,s2),corr(s4,s5) from root.db.d1 where time < 10 align by device
select corr(s1,s2) from root.db.d1 having corr(s1,s2) < 0
select corr(s1,s2) from root.db.d1,root.db.d2
select corr(s1,s2) from root.db.* group by level = 0
SELECT covar_pop(s3, s1) FROM root.db.d1
SELECT covar_samp(s6, s1) FROM root.db.d1
SELECT covar_pop(s1) FROM root.db.d1
select covar_pop(s1,s2),covar_samp(s1,s2),covar_pop(s4,s5),covar_samp(s4,s5) from root.db.d1
select covar_pop(s1,s2),covar_samp(s1,s2),covar_pop(s4,s5),covar_samp(s4,s5) from root.db.d1 where time < 10
select covar_pop(s1,s2),covar_samp(s1,s2),covar_pop(s4,s5),covar_samp(s4,s5) from root.db.d1 align by device
select covar_pop(s1,s2),covar_samp(s1,s2),covar_pop(s4,s5),covar_samp(s4,s5) from root.db.d1 where time < 10 align by device
select covar_pop(s1,s2),covar_samp(s1,s2) from root.db.d1 having covar_pop(s1,s2) < 0 and covar_samp(s1,s2) < 0
select covar_pop(s1,s2),covar_samp(s1,s2) from root.db.* group by level = 0
SELECT regr_slope(s3, s1) FROM root.db.d1
SELECT regr_intercept(s6, s1) FROM root.db.d1
SELECT regr_slope(s1) FROM root.db.d1
select regr_slope(s1,s2),regr_intercept(s1,s2),regr_slope(s4,s5),regr_intercept(s4,s5) from root.db.d1
select regr_slope(s1,s2),regr_intercept(s1,s2),regr_slope(s4,s5),regr_intercept(s4,s5) from root.db.d1 where time < 10
select regr_slope(s1,s2),regr_intercept(s1,s2),regr_slope(s4,s5),regr_intercept(s4,s5) from root.db.d1 align by device
select regr_slope(s1,s2),regr_intercept(s1,s2),regr_slope(s4,s5),regr_intercept(s4,s5) from root.db.d1 where time < 10 align by device
select regr_slope(s1,s2),regr_intercept(s1,s2) from root.db.d1 having regr_slope(s1,s2) < 0
select regr_slope(s1,s2),regr_intercept(s1,s2) from root.db.* group by level = 0
select regr_slope(s1,s2),regr_intercept(s1,s2) from root.db.d2
SELECT skewness(s3) FROM root.db.d1
SELECT kurtosis(s6) FROM root.db.d1
SELECT kurtosis(s1, s2) FROM root.db.d1
select skewness(s1),skewness(s2),kurtosis(s1),kurtosis(s2),skewness(s4),skewness(s5),kurtosis(s4),kurtosis(s5) from root.db.d1
select skewness(s1),skewness(s2),kurtosis(s1) from root.db.d1 where time < 10
select skewness(s1),skewness(s2),kurtosis(s1),kurtosis(s2) from root.db.d1 align by device
select skewness(s1),skewness(s2),kurtosis(s1),kurtosis(s2) from root.db.d1 where time < 10 align by device
select skewness(s2),kurtosis(s2) from root.db.d1 having skewness(s2) > 0
select skewness(s1),kurtosis(s1),skewness(s2),kurtosis(s2) from root.db.* group by level = 0
