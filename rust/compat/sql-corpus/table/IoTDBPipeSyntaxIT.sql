create pipe p1
create pipe p2 with extractor ('extractor'='iotdb-extractor')
create pipe p3 with extractor ('extractor'='iotdb-extractor') with processor ('processor'='do-nothing-processor')
