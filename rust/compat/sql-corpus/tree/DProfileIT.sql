create database root.vehicle
create timeseries root.vehicle.d1.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s2 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s1 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s2 with datatype=double, encoding=plain, compression=uncompressed
insert into root.test.db(time,s1) values (1,1)
insert into root.test.db(time,s1) values (2,2)
insert into root.test.db(time,s1) values (10000000000,1)
create function distinct as 'org.apache.iotdb.library.dprofile.UDTFDistinct'
create function histogram as 'org.apache.iotdb.library.dprofile.UDTFHistogram'
create function integral as 'org.apache.iotdb.library.dprofile.UDAFIntegral'
create function integralavg as 'org.apache.iotdb.library.dprofile.UDAFIntegralAvg'
create function mad as 'org.apache.iotdb.library.dprofile.UDAFMad'
create function median as 'org.apache.iotdb.library.dprofile.UDAFMedian'
create function percentile as 'org.apache.iotdb.library.dprofile.UDAFPercentile'
create function period as 'org.apache.iotdb.library.dprofile.UDAFPeriod'
create function qlb as 'org.apache.iotdb.library.dprofile.UDTFQLB'
create function resample as 'org.apache.iotdb.library.dprofile.UDTFResample'
create function sample as 'org.apache.iotdb.library.dprofile.UDTFSample'
create function segment as 'org.apache.iotdb.library.dprofile.UDTFSegment'
create function skew as 'org.apache.iotdb.library.dprofile.UDAFSkew'
create function spread as 'org.apache.iotdb.library.dprofile.UDAFSpread'
create function minmax as 'org.apache.iotdb.library.dprofile.UDTFMinMax'
create function zscore as 'org.apache.iotdb.library.dprofile.UDTFZScore'
create function spline as 'org.apache.iotdb.library.dprofile.UDTFSpline'
create function mvavg as 'org.apache.iotdb.library.dprofile.UDTFMvAvg'
create function acf as 'org.apache.iotdb.library.dprofile.UDTFACF'
create function pacf as 'org.apache.iotdb.library.dprofile.UDTFPACF'
create function consistency as 'org.apache.iotdb.library.dquality.UDTFConsistency'
create function timeliness as 'org.apache.iotdb.library.dquality.UDTFTimeliness'
create function completeness as 'org.apache.iotdb.library.dquality.UDTFCompleteness'
CREATE FUNCTION envelope AS 'org.apache.iotdb.library.frequency.UDFEnvelopeAnalysis'
select integral(d1.s1) from root.vehicle
select completeness(d2.s2) from root.vehicle
select integralavg(d1.s1) from root.vehicle
select integralavg(d2.s2) from root.vehicle
select timeliness(d1.s1) from root.vehicle
select timeliness(d2.s2) from root.vehicle
select median(d1.s1) from root.vehicle
select median(d2.s2) from root.vehicle
select consistency(d1.s1) from root.vehicle
select percentile(d1.s2,'rank'='0.7') from root.vehicle
select percentile(d2.s2,'rank'='0.3') from root.vehicle
select period(d2.s2) from root.vehicle
select skew(d1.s1) from root.vehicle
select skew(d2.s2) from root.vehicle
select spread(d1.s2) from root.vehicle
select spread(d2.s2) from root.vehicle
select acf(d2.s2) from root.vehicle
select distinct(d1.s1) from root.vehicle
select distinct(s1) from root.test.db align by device
select mvavg(d1.s1) from root.vehicle
select mvavg(d2.s2) from root.vehicle
select pacf(d2.s2) from root.vehicle
select qlb(d2.s2) from root.vehicle
select resample(d2.s1, 'every'='5s') from root.vehicle
select resample(d2.s2, 'every'='10s', 'aggr'='median') from root.vehicle
select sample(d2.s1, 'method'='reservoir','k'='5') from root.vehicle
select sample(d1.s2, 'method'='isometric','k'='5') from root.vehicle
select sample(d1.s2, 'method'='triangle','k'='5') from root.vehicle
select segment(d2.s2,'error'='10') from root.vehicle
select spline(d2.s1, 'points'='100') from root.vehicle
select zscore(d1.s2) from root.vehicle
select zscore(d2.s2) from root.vehicle
select envelope(s1,'frequency'='10') from root.**
