use std::collections::BTreeMap;

use iotdb_storage::{AlignedRow, AlignedTVList, TVList};
use proptest::prelude::*;
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

proptest! {
    #[test]
    fn proptest_tvlist_int64_matches_naive_btreemap(
        points in prop::collection::vec((0i64..25, any::<i64>()), 0..120)
    ) {
        let mut tv = TVList::new(TSDataType::Int64).unwrap();
        let mut naive: BTreeMap<i64, TsValue> = BTreeMap::new();
        for (t, v) in &points {
            let val = TsValue::Int64(*v);
            tv.put(*t, &val).unwrap();
            naive.insert(*t, val);
        }

        let expected: Vec<(i64, TsValue)> = naive.into_iter().collect();
        // Before in-place sort()
        prop_assert_eq!(tv.sorted_dedup_points(), expected.clone());
        // After in-place sort()
        tv.sort();
        prop_assert!(tv.is_sorted());
        prop_assert_eq!(tv.sorted_dedup_points(), expected.clone());
        // After compact_sorted_dedup()
        tv.compact_sorted_dedup();
        prop_assert_eq!(tv.row_count(), expected.len());
        prop_assert_eq!(tv.sorted_dedup_points(), expected);
    }

    #[test]
    fn proptest_tvlist_text_matches_naive_btreemap(
        points in prop::collection::vec((0i64..20, "[a-z0-9]{0,12}"), 0..100)
    ) {
        let mut tv = TVList::new(TSDataType::Text).unwrap();
        let mut naive: BTreeMap<i64, TsValue> = BTreeMap::new();
        for (t, s) in &points {
            let val = TsValue::Text(Binary::from(s.as_str()));
            tv.put(*t, &val).unwrap();
            naive.insert(*t, val);
        }
        let expected: Vec<(i64, TsValue)> = naive.into_iter().collect();
        prop_assert_eq!(tv.sorted_dedup_points(), expected.clone());
        tv.sort();
        prop_assert_eq!(tv.sorted_dedup_points(), expected);
    }

    #[test]
    fn proptest_aligned_tvlist_column_null_merge_matches_naive(
        rows in prop::collection::vec(
            (
                0i64..15,
                prop::option::of(any::<i32>()),
                prop::option::of(any::<bool>()),
                prop::option::of("[a-z]{1,6}"),
            ),
            0..100
        )
    ) {
        let mut atv = AlignedTVList::new(vec![
            TSDataType::Int32,
            TSDataType::Boolean,
            TSDataType::String,
        ])
        .unwrap();
        let mut naive: BTreeMap<i64, Vec<Option<TsValue>>> = BTreeMap::new();

        for (t, c0, c1, c2) in &rows {
            let vals = vec![
                c0.map(TsValue::Int32),
                c1.map(TsValue::Boolean),
                c2.as_ref().map(|s| TsValue::String(Binary::from(s.as_str()))),
            ];
            atv.put_row(*t, &vals).unwrap();
            let entry = naive.entry(*t).or_insert_with(|| vec![None, None, None]);
            for (idx, v_opt) in vals.into_iter().enumerate() {
                if v_opt.is_some() {
                    entry[idx] = v_opt;
                }
            }
        }

        let expected_ignore_all_null: Vec<AlignedRow> = naive
            .iter()
            .filter(|(_, vals)| vals.iter().any(Option::is_some))
            .map(|(&t, vals)| AlignedRow {
                time: t,
                values: vals.clone(),
            })
            .collect();
        let expected_keep_all_null: Vec<AlignedRow> = naive
            .into_iter()
            .map(|(t, vals)| AlignedRow {
                time: t,
                values: vals,
            })
            .collect();

        // Unsorted view
        prop_assert_eq!(atv.sorted_merged_rows(true), expected_ignore_all_null.clone());
        prop_assert_eq!(atv.sorted_merged_rows(false), expected_keep_all_null.clone());
        // Sorted view
        atv.sort();
        prop_assert!(atv.is_sorted());
        prop_assert_eq!(atv.sorted_merged_rows(true), expected_ignore_all_null);
        prop_assert_eq!(atv.sorted_merged_rows(false), expected_keep_all_null);
    }
}

#[test]
fn tvlist_all_10_types_extend_column_and_memory_size() {
    let cases = [
        (TSDataType::Boolean, TsValue::Boolean(true)),
        (TSDataType::Int32, TsValue::Int32(-7)),
        (TSDataType::Date, TsValue::Date(20240115)),
        (TSDataType::Int64, TsValue::Int64(9_000_000_000)),
        (TSDataType::Timestamp, TsValue::Timestamp(1_700_000_000_000)),
        (TSDataType::Float, TsValue::Float(1.5)),
        (TSDataType::Double, TsValue::Double(2.25)),
        (TSDataType::Text, TsValue::Text(Binary::from("abc"))),
        (TSDataType::String, TsValue::String(Binary::from("xyz"))),
        (
            TSDataType::Blob,
            TsValue::Blob(Binary::from(vec![1u8, 2, 3])),
        ),
    ];

    for (dt, val) in cases {
        let mut tv = TVList::new(dt).unwrap();
        let base_mem = tv.memory_size();
        tv.put(200, &val).unwrap();
        tv.put(100, &val).unwrap();
        assert!(!tv.is_sorted());
        assert_eq!(tv.min_time(), Some(100));
        assert_eq!(tv.max_time(), Some(200));
        assert!(tv.memory_size() > base_mem);
        let pts = tv.sorted_dedup_points();
        assert_eq!(pts.len(), 2);
        assert_eq!(pts[0].0, 100);
        assert_eq!(pts[1].0, 200);
    }

    // Type mismatch error
    let mut tv_int = TVList::new(TSDataType::Int32).unwrap();
    assert!(tv_int.put(1, &TsValue::Boolean(true)).is_err());

    // AlignedTVList dynamic extend_column
    let mut atv = AlignedTVList::new(vec![TSDataType::Int32]).unwrap();
    atv.put_row(10, &[Some(TsValue::Int32(1))]).unwrap();
    let new_col = atv.extend_column(TSDataType::String).unwrap();
    assert_eq!(new_col, 1);
    atv.put_row(10, &[None, Some(TsValue::String(Binary::from("late")))])
        .unwrap();
    let rows = atv.sorted_merged_rows(true);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0],
        AlignedRow {
            time: 10,
            values: vec![
                Some(TsValue::Int32(1)),
                Some(TsValue::String(Binary::from("late"))),
            ],
        }
    );
}
