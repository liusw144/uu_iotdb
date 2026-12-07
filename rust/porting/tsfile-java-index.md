# Apache TsFile 2.5.0 源码结构与移植顺序索引

> 源码位置：`rust/third_party/tsfile`（Git tag `v2.5.0`，commit `911a7e684e56fb2822c80009bce823e7ece0bd19`）
> 注意：TsFile 2.5.0 Java 侧拆分为 `java/common`（23 个文件，含 `TSDataType`、`Binary`、`BitMap`、`TsBlock` 接口）与 `java/tsfile`（595 个文件，主体实现）两个 Maven 模块；移植时需同时参考两者，另有 `cpp/src` 可作无 GC 实现对照。

## 1. 移植先后顺序（对应 P1 任务 DAG）

| 顺序 | 任务 | 目标模块 / 包 | 说明 |
|---:|---|---|---|
| 1 | `T1.1` | `common/enums`、`tsfile/file/metadata/enums`、`tsfile/file`、`tsfile/common/{conf,constant}` | `TSDataType`、`TSEncoding`、`CompressionType`、`MetaMarker`、默认配置与魔数常量 |
| 2 | `T1.2` | `common/utils`、`tsfile/utils`、`tsfile/common/bitStream` | `ReadWriteIOUtils`、`ReadWriteForEncodingUtils`、`BytesUtils`、`Binary`、`BitMap`、`DateUtils` |
| 3 | `T1.3` | `tsfile/file/metadata` (`IDeviceID`, `StringArrayDeviceID`, `PlainDeviceID`)、`idcolumn` | 设备 ID 序列化、比较序与哈希 |
| 4 | `T1.4` | `tsfile/compress` | `ICompressor` / `IUnCompressor`（UNCOMPRESSED, SNAPPY, GZIP, LZ4, ZSTD, LZMA2） |
| 5 | `T1.5a`–`T1.5i` | `tsfile/encoding/{encoder,decoder,bitpacking,fire}` | 全量编解码器与 `TSEncodingBuilder` / `Decoder` 工厂 |
| 6 | `T1.6` | `tsfile/file/metadata/statistics` | 11 种类型 `Statistics` 序列化、更新与合并 |
| 7 | `T1.7` | `tsfile/file/header` | `PageHeader`、`ChunkHeader`、`ChunkGroupHeader` |
| 8 | `T1.8` | `tsfile/file/metadata` | `ChunkMetadata`、`TimeseriesMetadata`、`Aligned*`、`MetadataIndexNode`、`TableSchema`、`TsFileMetadata` |
| 9 | `T1.9` | `tsfile/utils` (`BloomFilter`, `Murmur128Hash`) | 路径布隆过滤器 |
| 10 | `T1.10`–`T1.12` | `tsfile/read`、`read/reader/{page,chunk,series,block}`、`read/v4` | 非对齐、对齐与表模型（v4）文件顺序/索引读取器 |
| 11 | `T1.13` | `tsfile/read/{filter,expression,query,controller}` | 时间与值过滤下推、Page/Chunk 统计裁剪 |
| 12 | `T1.14`–`T1.16` | `tsfile/write/{page,chunk,writer,schema,record,v4}` | Page/Chunk/File 写入器、元数据索引树构建、`Tablet` 与 v4 写接口 |
| 13 | `T1.17` | `tsfile/write/writer/RestorableTsFileIOWriter`、`read/TsFileCheckStatus` | 截断恢复与自检 |
| 14 | `T1.18` / `T3.3` | `common/block`、`tsfile/read/common/block` | Arrow `RecordBatch` 互转；`TsBlock` / `TsBlockSerde`（供 P3 RPC 结果集使用） |
| - | 跳过 | `tsfile/external/commons/**` | Apache Commons 遮蔽拷贝，Rust 侧直接用标准库或原生 crate |
| - | 按需（延后） | `tsfile/encrypt` | 透明加密特性，默认未开启，需要时再单独拆任务 |

## 2. C++ 参考实现目录（`rust/third_party/tsfile/cpp/src`）

- `cpp/src/common` (50 C/C++ files)
- `cpp/src/compress` (16 C/C++ files)
- `cpp/src/cwrapper` (6 C/C++ files)
- `cpp/src/dataset` (2 C/C++ files)
- `cpp/src/encoding` (40 C/C++ files)
- `cpp/src/file` (13 C/C++ files)
- `cpp/src/parser` (17 C/C++ files)
- `cpp/src/reader` (67 C/C++ files)
- `cpp/src/utils` (6 C/C++ files)
- `cpp/src/writer` (18 C/C++ files)

## 3. Java 模块与类级清单（不含 `external/commons` 遮蔽包）

### 模块 java/common（23 个文件，3936 LOC）
- **$pkg** (4 files, 115 LOC): `MustOverride` (32), `TableModel` (30), `TreeModel` (30), `TsFileApi` (23)
- **$pkg** (1 files, 58 LOC): `TsBlockBuilderStatus` (58)
- **$pkg** (4 files, 435 LOC): `Column` (200), `ColumnBuilder` (90), `ColumnBuilderStatus` (79), `ColumnEncoding` (66)
- **$pkg** (2 files, 555 LOC): `ColumnCategory` (34), `TSDataType` (521)
- **$pkg** (1 files, 110 LOC): `Messages` (110)
- **$pkg** (10 files, 2626 LOC): `Accountable` (23), `Binary` (113), `BitMap` (229), `BitMapArrayImpl` (306), `BitMapImpl` (89), `BitMapLongImpl` (218), `Constants` (93), `PooledBinary` (145), `RamUsageEstimator` (646), `TsPrimitiveType` (764)
- **$pkg** (1 files, 37 LOC): `UnSupportedDataTypeException` (37)

### 模块 java/tsfile（470 个文件，71508 LOC）
- **$pkg** (4 files, 479 LOC): `BitInputStream` (230), `BitOutputStream` (172), `BitStream` (33), `ByteBufferBackedInputStream` (44)
- **$pkg** (2 files, 86 LOC): `Cache` (25), `LRUCache` (61)
- **$pkg** (2 files, 763 LOC): `TSFileConfig` (577), `TSFileDescriptor` (186)
- **$pkg** (3 files, 111 LOC): `JsonFormatConstant` (39), `QueryConstant` (29), `TsFileConstant` (43)
- **$pkg** (8 files, 1122 LOC): `DenseDfaMatcher` (186), `DFA` (84), `FjsMatcher` (199), `LikeMatcher` (239), `LikePattern` (81), `Matcher` (23), `NFA` (149), `NfaMatcher` (161)
- **$pkg** (4 files, 136 LOC): `Any` (45), `Literal` (38), `Pattern` (21), `ZeroOrMore` (32)
- **$pkg** (4 files, 211 LOC): `BufferDeserializer` (23), `CompatibilityUtils` (71), `DeserializeConfig` (93), `StreamDeserializer` (24)
- **$pkg** (2 files, 748 LOC): `ICompressor` (406), `IUnCompressor` (342)
- **$pkg** (2 files, 312 LOC): `IntPacker` (149), `LongPacker` (163)
- **$pkg** (35 files, 3996 LOC): `BitmapDecoder` (201), `CamelDecoder` (243), `Decoder` (77), `DecoderWrapper` (70), `DeltaBinaryDecoder` (206), `DictionaryDecoder` (73), `DoublePrecisionChimpDecoder` (44), `DoublePrecisionDecoderV1` (108), `DoublePrecisionDecoderV2` (46), `DoubleRLBEDecoder` (30), `DoubleSprintzDecoder` (131), `FloatDecoder` (184), `FloatRLBEDecoder` (30), `FloatSprintzDecoder` (132), `GorillaDecoderV1` (115), `GorillaDecoderV2` (109), `IntChimpDecoder` (142), `IntGorillaDecoder` (80), `IntRLBEDecoder` (190), `IntRleDecoder` (102), `IntSprintzDecoder` (120), `IntZigzagDecoder` (81), `LongChimpDecoder` (141), `LongGorillaDecoder` (79), `LongRLBEDecoder` (191), `LongRleDecoder` (98), `LongSprintzDecoder` (119), `LongZigzagDecoder` (87), `PlainDecoder` (75), `RegularDataDecoder` (241), `RleDecoder` (212), `SinglePrecisionChimpDecoder` (44), `SinglePrecisionDecoderV1` (104), `SinglePrecisionDecoderV2` (46), `SprintzDecoder` (45)
- **$pkg** (37 files, 5279 LOC): `BitmapEncoder` (119), `CamelEncoder` (254), `DeltaBinaryEncoder` (281), `DictionaryEncoder` (102), `DoublePrecisionChimpEncoder` (47), `DoublePrecisionEncoderV1` (105), `DoublePrecisionEncoderV2` (47), `DoubleRLBE` (30), `DoubleSprintzEncoder` (145), `Encoder` (101), `FloatEncoder` (206), `FloatRLBE` (30), `FloatSprintzEncoder` (139), `GorillaEncoderV1` (73), `GorillaEncoderV2` (91), `IntChimpEncoder` (169), `IntGorillaEncoder` (136), `IntRLBE` (255), `IntRleEncoder` (112), `IntSprintzEncoder` (142), `IntZigzagEncoder` (91), `LongChimpEncoder` (178), `LongGorillaEncoder` (136), `LongRLBE` (253), `LongRleEncoder` (108), `LongSprintzEncoder` (143), `LongZigzagEncoder` (101), `PlainEncoder` (104), `RegularDataEncoder` (321), `RLBE` (47), `RleEncoder` (286), `SDTEncoder` (373), `SinglePrecisionChimpEncoder` (47), `SinglePrecisionEncoderV1` (102), `SinglePrecisionEncoderV2` (47), `SprintzEncoder` (54), `TSEncodingBuilder` (304)
- **$pkg** (3 files, 140 LOC): `Fire` (51), `IntFire` (46), `LongFire` (43)
- **$pkg** (8 files, 599 LOC): `EncryptParameter` (33), `EncryptUtils` (312), `IDecryptor` (59), `IEncrypt` (27), `IEncryptor` (59), `NoDecryptor` (36), `NoEncryptor` (36), `UNENCRYPTED` (37)
- **$pkg** (9 files, 235 LOC): `IllegalDeviceIDException` (24), `NotCompatibleTsFileException` (28), `NotImplementedException` (28), `NullFieldException` (27), `PathParseException` (24), `StopReadTsFileByInterruptException` (21), `TsFileRuntimeException` (35), `TsFileSequenceReaderTimeseriesMetadataIteratorException` (24), `TsFileStatisticsMistakesException` (24)
- **$pkg** (1 files, 24 LOC): `CacheException` (24)
- **$pkg** (2 files, 58 LOC): `CompressionTypeNotSupportedException` (34), `GZIPCompressOverflowException` (24)
- **$pkg** (2 files, 60 LOC): `TsFileDecodingException` (30), `TsFileEncodingException` (30)
- **$pkg** (2 files, 56 LOC): `EncryptException` (27), `EncryptKeyLengthNotMatchException` (29)
- **$pkg** (3 files, 78 LOC): `QueryFilterOptimizationException` (24), `StatisticsClassException` (29), `UnSupportFilterDataTypeException` (25)
- **$pkg** (4 files, 106 LOC): `FileVersionTooOldException` (28), `NoColumnException` (24), `ReadProcessException` (30), `UnsupportedOrderingException` (24)
- **$pkg** (8 files, 221 LOC): `ConflictDataTypeException` (26), `NoDeviceException` (26), `NoMeasurementException` (26), `NoTableException` (24), `PageException` (32), `TsFileNotCompleteException` (25), `UnknownColumnTypeException` (30), `WriteProcessException` (32)
- **$pkg** (2 files, 88 LOC): `IMetadataIndexEntry` (29), `MetaMarker` (59)
- **$pkg** (3 files, 620 LOC): `ChunkGroupHeader` (117), `ChunkHeader` (344), `PageHeader` (159)
- **$pkg** (24 files, 3451 LOC): `AbstractAlignedChunkMetadata` (191), `AbstractAlignedTimeSeriesMetadata` (183), `AlignedChunkMetadata` (50), `AlignedTimeSeriesMetadata` (63), `ChunkGroupMetadata` (35), `ChunkMetadata` (383), `ColumnSchema` (40), `ColumnSchemaBuilder` (74), `DeviceMetadataIndexEntry` (83), `IChunkMetadata` (51), `IDeviceID` (154), `IMetadata` (34), `ITimeSeriesMetadata` (41), `LogicalTableSchema` (72), `MeasurementMetadataIndexEntry` (82), `MetadataIndexConstructor` (177), `MetadataIndexNode` (148), `PlainDeviceID` (177), `StringArrayDeviceID` (292), `TableDeviceChunkMetadata` (37), `TableDeviceTimeSeriesMetadata` (48), `TableSchema` (330), `TimeseriesMetadata` (425), `TsFileMetadata` (281)
- **$pkg** (4 files, 396 LOC): `CompressionType` (86), `EncryptionType` (73), `MetadataIndexNodeType` (86), `TSEncoding` (151)
- **$pkg** (3 files, 135 LOC): `FourOrHigherLevelDBExtractor` (40), `ThreeLevelDBExtractor` (44), `TwoLevelDBExtractor` (51)
- **$pkg** (13 files, 2284 LOC): `BinaryStatistics` (180), `BlobStatistics` (105), `BooleanStatistics` (188), `DateStatistics` (26), `DoubleStatistics` (244), `FloatStatistics` (233), `IntegerStatistics` (231), `LongStatistics` (231), `ObjectStatistics` (105), `Statistics` (375), `StringStatistics` (223), `TimestampStatistics` (26), `TimeStatistics` (117)
- **$pkg** (3 files, 105 LOC): `FSFactoryProducer` (48), `FSPath` (33), `FSType` (24)
- **$pkg** (5 files, 205 LOC): `FileInputFactory` (24), `HDFSInputFactory` (48), `HybridFileInputFactory` (56), `LocalFSInputFactory` (29), `OSFileInputFactory` (48)
- **$pkg** (5 files, 218 LOC): `FileOutputFactory` (23), `HDFSOutputFactory` (48), `HybridFileOutputFactory` (55), `LocalFSOutputFactory` (44), `OSFileOutputFactory` (48)
- **$pkg** (5 files, 846 LOC): `FSFactory` (132), `HDFSFactory` (222), `HybridFSFactory` (146), `LocalFSFactory` (124), `OSFSFactory` (222)
- **$pkg** (10 files, 4121 LOC): `LazyTsFileDeviceIterator` (208), `TimeValuePair` (86), `TsFileAlignedSeriesReaderIterator` (102), `TsFileCheckStatus` (28), `TsFileDeviceIterator` (66), `TsFileReader` (80), `TsFileRestorableReader` (83), `TsFileSequenceReader` (3177), `TsFileSequenceReaderTimeseriesMetadataIterator` (232), `UnClosedTsFileReader` (59)
- **$pkg** (13 files, 2463 LOC): `BatchData` (650), `BatchDataFactory` (39), `Chunk` (308), `DescReadBatchData` (76), `DescReadWriteBatchData` (342), `Field` (142), `FullPath` (55), `IBatchDataIterator` (28), `Path` (252), `RowRecord` (116), `SignalBatchData` (38), `TimeRange` (368), `TimeSeries` (49)
- **$pkg** (3 files, 864 LOC): `TsBlock` (492), `TsBlockBuilder` (237), `TsBlockUtil` (135)
- **$pkg** (29 files, 4779 LOC): `BinaryArrayColumnEncoder` (86), `BinaryColumn` (292), `BinaryColumnBuilder` (164), `BooleanColumn` (281), `BooleanColumnBuilder` (136), `ByteArrayColumnEncoder` (54), `ColumnEncoder` (106), `ColumnEncoderFactory` (45), `ColumnFactory` (28), `ColumnUtil` (101), `DictionaryColumn` (556), `DictionaryColumnEncoder` (57), `DictionaryId` (68), `DoubleColumn` (269), `DoubleColumnBuilder` (148), `FloatColumn` (281), `FloatColumnBuilder` (140), `Int32ArrayColumnEncoder` (58), `Int64ArrayColumnEncoder` (58), `IntColumn` (333), `IntColumnBuilder` (152), `LongColumn` (281), `LongColumnBuilder` (140), `NullColumn` (151), `RunLengthColumnEncoder` (50), `RunLengthEncodedColumn` (250), `TimeColumn` (250), `TimeColumnBuilder` (128), `TsBlockSerde` (116)
- **$pkg** (3 files, 239 LOC): `PathNodesGenerator` (85), `PathParseError` (59), `PathVisitor` (95)
- **$pkg** (21 files, 5409 LOC): `AbstractIntType` (459), `AbstractLongType` (455), `AbstractType` (160), `AbstractVarcharType` (407), `BinaryType` (43), `BlobType` (431), `BooleanType` (444), `DateType` (286), `DoubleType` (473), `FloatType` (471), `IntType` (42), `LongType` (42), `ObjectType` (422), `RowType` (166), `StringType` (53), `TimestampType` (52), `Type` (473), `TypeEnum` (35), `TypeFactory` (65), `UnknownType` (91), `VectorType` (339)
- **$pkg** (6 files, 276 LOC): `BooleanTypeService` (44), `DoubleTypeService` (44), `FloatTypeService` (44), `IntTypeService` (44), `LongTypeService` (44), `TypeService` (56)
- **$pkg** (6 files, 661 LOC): `CachedChunkLoaderImpl` (124), `DeviceMetaIterator` (124), `IChunkLoader` (33), `IChunkMetadataLoader` (26), `IMetadataQuerier` (77), `MetadataQuerierByFileImpl` (277)
- **$pkg** (6 files, 265 LOC): `ExpressionTree` (63), `ExpressionType` (41), `IBinaryExpression` (25), `IExpression` (26), `IUnaryExpression` (24), `QueryExpression` (86)
- **$pkg** (3 files, 322 LOC): `BinaryExpression` (151), `GlobalTimeExpression` (82), `SingleSeriesExpression` (89)
- **$pkg** (1 files, 230 LOC): `ExpressionOptimizer` (230)
- **$pkg** (1 files, 44 LOC): `PredicateRemoveNotRewriter` (44)
- **$pkg** (6 files, 750 LOC): `BinaryLogicalFilter` (58), `CompareNullFilter` (39), `Filter` (267), `OperatorType` (82), `TimeFilter` (133), `ValueFilter` (171)
- **$pkg** (4 files, 502 LOC): `FilterFactory` (68), `TagFilterBuilder` (112), `TimeFilterApi` (116), `ValueFilterApi` (206)
- **$pkg** (11 files, 2716 LOC): `And` (173), `ExtractTimeFilterOperators` (555), `ExtractValueFilterOperators` (294), `FalseLiteralFilter` (137), `GroupByFilter` (136), `GroupByMonthFilter` (256), `Not` (198), `Or` (223), `TimeFilterOperators` (513), `ValueIsNotNullOperator` (117), `ValueIsNullOperator` (114)
- **$pkg** (9 files, 1062 LOC): `AbstractResultSet` (160), `DataSetWithoutTimeGenerator` (136), `DataSetWithTimeGenerator` (88), `QueryDataSet` (215), `ResultSet` (70), `ResultSetMetadata` (29), `ResultSetMetadataImpl` (54), `TableResultSet` (177), `TreeResultSet` (133)
- **$pkg** (4 files, 473 LOC): `ExecutorWithTimeGenerator` (110), `QueryExecutor` (25), `TableQueryExecutor` (144), `TsFileExecutor` (194)
- **$pkg** (2 files, 117 LOC): `DeviceQueryTask` (62), `DeviceTaskIterator` (55)
- **$pkg** (2 files, 173 LOC): `TimeGenerator` (118), `TsFileTimeGenerator` (55)
- **$pkg** (5 files, 332 LOC): `AndNode` (96), `LeafNode` (81), `Node` (25), `NodeType` (25), `OrNode` (105)
- **$pkg** (8 files, 835 LOC): `BufferedTsFileInput` (174), `IBatchReader` (26), `IChunkReader` (29), `IPageReader` (53), `IPointReader` (28), `LocalTsFileInput` (112), `TsFileInput` (121), `TsFileLastReader` (292)
- **$pkg** (3 files, 431 LOC): `DeviceOrderedTsBlockReader` (87), `SingleDeviceTsBlockReader` (305), `TsBlockReader` (39)
- **$pkg** (7 files, 845 LOC): `AbstractAlignedChunkReader` (261), `AbstractChunkReader` (86), `AlignedChunkReader` (102), `AlignedChunkReaderWithoutStatistics` (39), `ChunkReader` (233), `ChunkReaderWithoutStatistics` (31), `TableChunkReader` (93)
- **$pkg** (8 files, 1461 LOC): `AbstractAlignedPageReader` (398), `AlignedPageReader` (197), `LazyLoadAlignedPagePointReader` (91), `LazyLoadPageData` (70), `PageReader` (243), `TablePageReader` (124), `TimePageReader` (98), `ValuePageReader` (240)
- **$pkg** (5 files, 453 LOC): `AbstractFileSeriesReader` (90), `EmptyFileSeriesReader` (48), `FileSeriesReader` (81), `FileSeriesReaderByTimestamp` (150), `PaginationController` (84)
- **$pkg** (6 files, 419 LOC): `DeviceTableModelReader` (118), `ITsFileReader` (47), `ITsFileTreeReader` (47), `TsFileReaderBuilder` (42), `TsFileTreeReader` (118), `TsFileTreeReaderBuilder` (47)
- **$pkg** (28 files, 7960 LOC): `BloomFilter` (166), `BytesUtils` (895), `DateUtils` (86), `EncodingTypeServices` (180), `FilePathUtils` (112), `FilterDeserialize` (386), `FSUtils` (134), `Loader` (54), `LongHeapPriorityQueue` (142), `LongOpenHashSet` (293), `MeasurementGroup` (55), `Murmur128Hash` (175), `NoSyncBufferedInputStream` (330), `NoSyncBufferedOutputStream` (123), `Pair` (88), `Preconditions` (34), `PublicBAOS` (144), `ReadWriteForEncodingUtils` (327), `ReadWriteIOUtils` (1188), `StringContainer` (373), `TimeDuration` (174), `TsFileGeneratorUtils` (429), `TsFileSketchTool` (683), `TsFileTablePointCountTool` (299), `TsFileUtils` (50), `TypeServices` (606), `ValueFilterTypeServices` (372), `WriteUtils` (62)
- **$pkg** (1 files, 748 LOC): `TsFileWriter` (748)
- **$pkg** (10 files, 2414 LOC): `AlignedChunkGroupWriterImpl` (331), `AlignedChunkWriterImpl` (465), `ChunkWriterImpl` (473), `IChunkGroupWriter` (86), `IChunkWriter` (59), `NonAlignedChunkGroupWriterImpl` (189), `TableChunkGroupWriterImpl` (31), `TabletWriteContext` (60), `TimeChunkWriter` (306), `ValueChunkWriter` (414)
- **$pkg** (3 files, 948 LOC): `PageWriter` (297), `TimePageWriter` (190), `ValuePageWriter` (461)
- **$pkg** (2 files, 1303 LOC): `Tablet` (1145), `TSRecord` (158)
- **$pkg** (8 files, 506 LOC): `BooleanDataPoint` (55), `DataPoint` (123), `DateDataPoint` (52), `DoubleDataPoint` (55), `FloatDataPoint` (55), `IntDataPoint` (55), `LongDataPoint` (55), `StringDataPoint` (56)
- **$pkg** (7 files, 1468 LOC): `IMeasurementSchema` (73), `MeasurementSchema` (397), `MeasurementSchemaBuilder` (124), `MeasurementSchemaType` (32), `Schema` (139), `TimeseriesSchema` (229), `VectorMeasurementSchema` (474)
- **$pkg** (7 files, 908 LOC): `AbstractTableModelTsFileWriter` (248), `DeviceTableModelWriter` (148), `ITsFileWriter` (34), `TableTsBlock2TsFileWriter` (225), `TsFileTreeWriter` (122), `TsFileTreeWriterBuilder` (60), `TsFileWriterBuilder` (71)
- **$pkg** (8 files, 1513 LOC): `FlushChunkMetadataListener` (28), `ForceAppendTsFileWriter` (88), `IDataWriter` (20), `LocalTsFileOutput` (91), `RestorableTsFileIOWriter` (295), `TsFileIOWriter` (861), `TsFileIOWriterEndFileTest` (47), `TsFileOutput` (83)
- **$pkg** (2 files, 330 LOC): `DiskTSMIterator` (126), `TSMIterator` (204)

### 模块 java/tools（15 个文件，3535 LOC）
- **$pkg** (15 files, 3535 LOC): `ArrowSourceReader` (367), `AutoSchemaInferer` (191), `CsvSourceReader` (301), `DateTimeUtils` (477), `ImportExecutor` (118), `ImportSchema` (205), `ImportSchemaParser` (204), `ParquetSourceReader` (336), `SchemaParser` (265), `SourceBatch` (69), `SourceReader` (43), `TabletBuilder` (199), `TimeConverter` (137), `TsFileTool` (377), `ValueConverter` (246)
