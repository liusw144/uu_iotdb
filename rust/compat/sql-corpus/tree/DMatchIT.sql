create database root.vehicle
create timeseries root.vehicle.d1.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s2 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s3 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s4 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s5 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s6 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s7 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s8 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s2 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s3 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s4 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s5 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s6 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s7 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s8 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d3.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d3.s2 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d3.s3 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d3.s4 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d4.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d4.s2 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d4.s3 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d4.s4 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d4.s5 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d4.s6 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d4.s7 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d4.s8 with datatype=double, encoding=plain, compression=uncompressed
create function cov as 'org.apache.iotdb.library.dmatch.UDAFCov'
create function dtw as 'org.apache.iotdb.library.dmatch.UDAFDtw'
create function pearson as 'org.apache.iotdb.library.dmatch.UDAFPearson'
create function ptnsym as 'org.apache.iotdb.library.dmatch.UDTFPtnSym'
create function xcorr as 'org.apache.iotdb.library.dmatch.UDTFXCorr'
select cov(d1.s1,d1.s5) from root.vehicle
select cov(d1.s2,d1.s6) from root.vehicle
select cov(d1.s3,d1.s7) from root.vehicle
select cov(d1.s4,d1.s8) from root.vehicle
select dtw(d2.s1,d2.s5) from root.vehicle
select dtw(d2.s2,d2.s6) from root.vehicle
select dtw(d2.s3,d2.s7) from root.vehicle
select dtw(d2.s4,d2.s8) from root.vehicle
select pearson(d1.s1,d1.s5) from root.vehicle
select pearson(d1.s2,d1.s6) from root.vehicle
select pearson(d1.s3,d1.s7) from root.vehicle
select pearson(d1.s4,d1.s8) from root.vehicle
select ptnsym(d3.s1, 'window'='5', 'threshold'='0') from root.vehicle
select ptnsym(d3.s2, 'window'='5', 'threshold'='0') from root.vehicle
select ptnsym(d3.s3, 'window'='5', 'threshold'='0') from root.vehicle
select ptnsym(d3.s4, 'window'='5', 'threshold'='0') from root.vehicle
select xcorr(d4.s1,d4.s5) from root.vehicle
select xcorr(d4.s2, d4.s6) from root.vehicle
select xcorr(d4.s3, d4.s7) from root.vehicle
select xcorr(d4.s4,d4.s8) from root.vehicle
