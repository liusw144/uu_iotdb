flush
flush
flush
flush
flush
flush
flush
flush
flush
flush
flush
flush
flush
flush
flush
flush
flush
flush
flush
flush
flush
flush
flush
create pipe testPipe with sink ( 'sink'='iotdb-thrift-sink', 'sink.ip'='127.0.0.1', 'sink.port'='6668' )
drop pipe testPipe
start pipe testPipe
stop pipe testPipe
create pipePlugin TestProcessor as 'org.apache.iotdb.db.pipe.example.TestProcessor' USING URI 'xxx'
drop pipePlugin TestProcessor
