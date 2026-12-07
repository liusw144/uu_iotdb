// Criterion benchmarks for TsFile encodings and full-file write/read throughput (T1.19).

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use tsfile::encoding::{get_decoder_by_type, get_encoder_by_type};
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::{TsFileSequenceReader, TsValue};
use tsfile::writer::{Tablet, TsFileWriter};

const N: usize = 10_000;

fn bench_encodings(c: &mut Criterion) {
    let mut group = c.benchmark_group("encoding_10k");
    group.throughput(Throughput::Elements(N as u64));

    // 1. TS_2DIFF (INT64 timestamps)
    let timestamps: Vec<i64> = (0..N as i64).map(|i| 1_700_000_000_000 + i * 10).collect();
    let mut ts_encoded = Vec::new();
    {
        let mut enc = get_encoder_by_type(TSEncoding::Ts2Diff, TSDataType::Int64).unwrap();
        for &t in &timestamps {
            enc.encode_i64(t, &mut ts_encoded).unwrap();
        }
        enc.flush(&mut ts_encoded).unwrap();
    }

    group.bench_function(BenchmarkId::new("encode", "TS_2DIFF_INT64"), |b| {
        b.iter(|| {
            let mut out = Vec::with_capacity(ts_encoded.len());
            let mut enc = get_encoder_by_type(TSEncoding::Ts2Diff, TSDataType::Int64).unwrap();
            for &t in black_box(&timestamps) {
                enc.encode_i64(t, &mut out).unwrap();
            }
            enc.flush(&mut out).unwrap();
            black_box(out)
        });
    });

    group.bench_function(BenchmarkId::new("decode", "TS_2DIFF_INT64"), |b| {
        b.iter(|| {
            let mut buf = black_box(ts_encoded.as_slice());
            let mut dec = get_decoder_by_type(TSEncoding::Ts2Diff, TSDataType::Int64).unwrap();
            let mut sum = 0i64;
            while dec.has_next(&mut buf).unwrap() {
                sum = sum.wrapping_add(dec.read_i64(&mut buf).unwrap());
            }
            black_box(sum)
        });
    });

    // 2. GORILLA (DOUBLE sensor values)
    let doubles: Vec<f64> = (0..N)
        .map(|i| 20.0 + ((i as f64) * 0.01).sin() * 5.0)
        .collect();
    let mut gor_encoded = Vec::new();
    {
        let mut enc = get_encoder_by_type(TSEncoding::Gorilla, TSDataType::Double).unwrap();
        for &v in &doubles {
            enc.encode_f64(v, &mut gor_encoded).unwrap();
        }
        enc.flush(&mut gor_encoded).unwrap();
    }

    group.bench_function(BenchmarkId::new("encode", "GORILLA_DOUBLE"), |b| {
        b.iter(|| {
            let mut out = Vec::with_capacity(gor_encoded.len());
            let mut enc = get_encoder_by_type(TSEncoding::Gorilla, TSDataType::Double).unwrap();
            for &v in black_box(&doubles) {
                enc.encode_f64(v, &mut out).unwrap();
            }
            enc.flush(&mut out).unwrap();
            black_box(out)
        });
    });

    group.bench_function(BenchmarkId::new("decode", "GORILLA_DOUBLE"), |b| {
        b.iter(|| {
            let mut buf = black_box(gor_encoded.as_slice());
            let mut dec = get_decoder_by_type(TSEncoding::Gorilla, TSDataType::Double).unwrap();
            let mut sum = 0.0f64;
            while dec.has_next(&mut buf).unwrap() {
                sum += dec.read_f64(&mut buf).unwrap();
            }
            black_box(sum)
        });
    });

    // 3. RLE (INT32)
    let ints: Vec<i32> = (0..N).map(|i| (i / 16) as i32).collect();
    let mut rle_encoded = Vec::new();
    {
        let mut enc = get_encoder_by_type(TSEncoding::Rle, TSDataType::Int32).unwrap();
        for &v in &ints {
            enc.encode_i32(v, &mut rle_encoded).unwrap();
        }
        enc.flush(&mut rle_encoded).unwrap();
    }

    group.bench_function(BenchmarkId::new("encode", "RLE_INT32"), |b| {
        b.iter(|| {
            let mut out = Vec::with_capacity(rle_encoded.len());
            let mut enc = get_encoder_by_type(TSEncoding::Rle, TSDataType::Int32).unwrap();
            for &v in black_box(&ints) {
                enc.encode_i32(v, &mut out).unwrap();
            }
            enc.flush(&mut out).unwrap();
            black_box(out)
        });
    });

    group.bench_function(BenchmarkId::new("decode", "RLE_INT32"), |b| {
        b.iter(|| {
            let mut buf = black_box(rle_encoded.as_slice());
            let mut dec = get_decoder_by_type(TSEncoding::Rle, TSDataType::Int32).unwrap();
            let mut sum = 0i64;
            while dec.has_next(&mut buf).unwrap() {
                sum += dec.read_i32(&mut buf).unwrap() as i64;
            }
            black_box(sum)
        });
    });

    group.finish();
}

fn bench_full_tsfile(c: &mut Criterion) {
    let mut group = c.benchmark_group("full_tsfile_10k");
    group.throughput(Throughput::Elements(N as u64));

    let schema = MeasurementSchema::new(
        "temp",
        TSDataType::Double,
        TSEncoding::Gorilla,
        CompressionType::Lz4,
        None,
    );
    let mut tablet = Tablet::new_tree("root.bench.d1", vec![schema.clone()]);
    for i in 0..N as i64 {
        tablet
            .add_row(
                1_700_000_000_000 + i * 10,
                vec![Some(TsValue::Double(
                    20.0 + ((i as f64) * 0.01).sin() * 5.0,
                ))],
            )
            .unwrap();
    }

    let tsfile_bytes = {
        let mut w = TsFileWriter::in_memory().unwrap();
        w.register_timeseries("root.bench.d1", schema.clone())
            .unwrap();
        w.write_tree(&tablet).unwrap();
        w.close().unwrap()
    };

    group.bench_function("write_10k_gorilla_lz4", |b| {
        b.iter(|| {
            let mut w = TsFileWriter::in_memory().unwrap();
            w.register_timeseries("root.bench.d1", schema.clone())
                .unwrap();
            w.write_tree(black_box(&tablet)).unwrap();
            black_box(w.close().unwrap())
        });
    });

    group.bench_function("read_10k_gorilla_lz4", |b| {
        b.iter(|| {
            let r = TsFileSequenceReader::from_bytes(black_box(tsfile_bytes.clone())).unwrap();
            let dev = tsfile::DeviceID::from_path_str("root.bench.d1").unwrap();
            let res = r
                .query_series(&dev, "temp", None, tsfile::reader::Pagination::unlimited())
                .unwrap();
            black_box(res.points.len())
        });
    });

    group.finish();
}

criterion_group!(benches, bench_encodings, bench_full_tsfile);
criterion_main!(benches);
