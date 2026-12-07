create database root.vehicle
create timeseries root.vehicle.d1.s1 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s2 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s3 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s1 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s2 with datatype=double, encoding=plain, compression=uncompressed
create function conv as 'org.apache.iotdb.library.frequency.UDTFConv'
create function deconv as 'org.apache.iotdb.library.frequency.UDTFDeconv'
create function dwt as 'org.apache.iotdb.library.frequency.UDTFDWT'
create function fft as 'org.apache.iotdb.library.frequency.UDTFFFT'
create function highpass as 'org.apache.iotdb.library.frequency.UDTFHighPass'
create function idwt as 'org.apache.iotdb.library.frequency.UDTFIDWT'
create function lowpass as 'org.apache.iotdb.library.frequency.UDTFLowPass'
select conv(d1.s1, d1.s2) from root.vehicle
select deconv(d2.s1,d2.s2) from root.vehicle
select deconv(d2.s1,d2.s2,'result'='remainder') from root.vehicle
select dwt(d2.s3,'method'='haar') from root.vehicle
select dwt(d2.s3,'method'='DB4') from root.vehicle
select fft(d1.s1) from root.vehicle
select highpass(d1.s3,'wpass'='0.5') from root.vehicle
select d1.s1 from root.vehicle
select lowpass(d1.s3,'wpass'='0.5') from root.vehicle
select d1.s2 from root.vehicle
