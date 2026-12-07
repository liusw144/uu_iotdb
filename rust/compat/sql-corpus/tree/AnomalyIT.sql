create database root.vehicle
create timeseries root.vehicle.d0.s0 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s2 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s3 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s4 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s2 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s3 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s4 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d3.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d3.s2 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d3.s3 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d3.s4 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d3.s5 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d3.s6 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d3.s7 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d3.s8 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d4.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d4.s2 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d4.s3 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d4.s4 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d6.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d6.s2 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d6.s3 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d6.s4 with datatype=double, encoding=plain, compression=uncompressed
create function iqr as 'org.apache.iotdb.library.anomaly.UDTFIQR'
create function ksigma as 'org.apache.iotdb.library.anomaly.UDTFKSigma'
create function missdetect as 'org.apache.iotdb.library.anomaly.UDTFMissDetect'
create function lof as 'org.apache.iotdb.library.anomaly.UDTFLOF'
create function range as 'org.apache.iotdb.library.anomaly.UDTFRange'
create function TwoSidedFilter as 'org.apache.iotdb.library.anomaly.UDTFTwoSidedFilter'
create function outlier as 'org.apache.iotdb.library.anomaly.UDTFOutlier'
select iqr(d1.s1) from root.vehicle
select iqr(d1.s2) from root.vehicle
select iqr(d1.s3) from root.vehicle
select iqr(d1.s4) from root.vehicle
select ksigma(d2.s1,"k"="1.0") from root.vehicle
select ksigma(d2.s2,"k"="1.0") from root.vehicle
select ksigma(d2.s3,"k"="1.0") from root.vehicle
select ksigma(d2.s4,"k"="1.0") from root.vehicle
select missdetect(d4.s1,'minlen'='10') from root.vehicle
select missdetect(d4.s2,'minlen'='10') from root.vehicle
select missdetect(d4.s3,'minlen'='10') from root.vehicle
select missdetect(d4.s4,'minlen'='10') from root.vehicle
select lof(d3.s1,d3.s5) from root.vehicle
select lof(d3.s2,d3.s6) from root.vehicle
select lof(d3.s3,d3.s7) from root.vehicle
select lof(d3.s4,d3.s8) from root.vehicle
select range(d1.s1,"lower_bound"="-5.0","upper_bound"="5.0") from root.vehicle
select range(d1.s2,"lower_bound"="-5.0","upper_bound"="5.0") from root.vehicle
select range(d1.s3,"lower_bound"="-5.0","upper_bound"="5.0") from root.vehicle
select range(d1.s4,"lower_bound"="-5.0","upper_bound"="5.0") from root.vehicle
select TwoSidedFilter(d6.s1, 'len'='3', 'threshold'='0.3') from root.vehicle
select TwoSidedFilter(d6.s2, 'len'='3', 'threshold'='0.3') from root.vehicle
select TwoSidedFilter(d6.s3, 'len'='3', 'threshold'='0.3') from root.vehicle
select TwoSidedFilter(d6.s4, 'len'='3', 'threshold'='0.3') from root.vehicle
select outlier(d0.s0, "r"="5", "k"="4", "w"="10", "s"="5") from root.vehicle
