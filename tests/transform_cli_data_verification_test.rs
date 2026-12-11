use arrow::array::{Array, ArrayRef, Int32Array, Int64Array, ListArray, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Float64Type, Schema};
use assert_cmd::cargo;
use datafusion::prelude::*;
use rand::{RngExt, SeedableRng, rngs::SmallRng};
use silk_chiffon_test_support::{TestBatch, TestExtract, TestFile};
use std::sync::Arc;
use tempfile::TempDir;

fn count_rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(|b| b.num_rows()).sum()
}

#[test]
fn test_arrow_to_arrow() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[1, 2, 3], &["a", "b", "c"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    assert_eq!(TestExtract::i32_all(&batches, "id"), vec![1, 2, 3]);
    assert_eq!(
        TestExtract::string_all(&batches, "name"),
        vec!["a", "b", "c"]
    );
}

#[test]
fn test_relative_output_paths_complete_for_all_formats() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let batch = TestBatch::simple_with(&[1, 2, 3], &["a", "b", "c"]);
    TestFile::write_arrow_batch(&input, &batch);

    for format in ["arrow", "parquet", "vortex"] {
        let output = format!("output.{format}");
        cargo::cargo_bin_cmd!("silk-chiffon")
            .current_dir(temp_dir.path())
            .args(["transform", "--from", "input.arrow", "--to", &output])
            .assert()
            .success();
        assert!(temp_dir.path().join(output).exists());
    }
}

#[test]
fn test_arrow_to_parquet() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.parquet");

    let batch = TestBatch::simple_with(&[10, 20, 30], &["x", "y", "z"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
        ])
        .assert()
        .success();

    let batches = TestFile::read_parquet(&output);
    assert_eq!(TestExtract::i32_all(&batches, "id"), vec![10, 20, 30]);
    assert_eq!(
        TestExtract::string_all(&batches, "name"),
        vec!["x", "y", "z"]
    );
}

#[test]
fn test_merge_two_files() {
    let temp_dir = TempDir::new().unwrap();
    let input1 = temp_dir.path().join("input1.arrow");
    let input2 = temp_dir.path().join("input2.arrow");
    let output = temp_dir.path().join("merged.arrow");

    let batch1 = TestBatch::simple_with(&[1, 2], &["a", "b"]);
    let batch2 = TestBatch::simple_with(&[3, 4], &["c", "d"]);
    TestFile::write_arrow_batch(&input1, &batch1);
    TestFile::write_arrow_batch(&input2, &batch2);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input1.to_str().unwrap(),
            "--from",
            input2.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    assert_eq!(count_rows(&batches), 4);

    let mut ids = TestExtract::i32_all(&batches, "id");
    ids.sort();
    assert_eq!(ids, vec![1, 2, 3, 4]);
}

#[test]
fn test_merge_with_glob() {
    let temp_dir = TempDir::new().unwrap();
    let input1 = temp_dir.path().join("data1.arrow");
    let input2 = temp_dir.path().join("data2.arrow");
    let input3 = temp_dir.path().join("data3.arrow");
    let output = temp_dir.path().join("merged.parquet");

    TestFile::write_arrow_batch(&input1, &TestBatch::simple_with(&[1], &["a"]));
    TestFile::write_arrow_batch(&input2, &TestBatch::simple_with(&[2], &["b"]));
    TestFile::write_arrow_batch(&input3, &TestBatch::simple_with(&[3], &["c"]));

    let glob_pattern = temp_dir.path().join("data*.arrow");

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from-pattern",
            glob_pattern.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
        ])
        .assert()
        .success();

    let batches = TestFile::read_parquet(&output);
    let mut ids = TestExtract::i32_all(&batches, "id");
    ids.sort();
    assert_eq!(ids, vec![1, 2, 3]);
}

#[test]
fn test_merge_with_unicode_file_url_pattern() {
    let temp_dir = TempDir::new().unwrap();
    let input_dir = temp_dir.path().join("données");
    std::fs::create_dir(&input_dir).unwrap();
    let input1 = input_dir.join("entrée-1.arrow");
    let input2 = input_dir.join("entrée-2.arrow");
    let output = temp_dir.path().join("merged.arrow");

    TestFile::write_arrow_batch(&input1, &TestBatch::simple_with(&[1], &["a"]));
    TestFile::write_arrow_batch(&input2, &TestBatch::simple_with(&[2], &["b"]));

    let pattern = url::Url::from_directory_path(&input_dir)
        .unwrap()
        .join("*.arrow")
        .unwrap();
    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from-pattern",
            pattern.as_str(),
            "--to",
            output.to_str().unwrap(),
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    let mut ids = TestExtract::i32_all(&batches, "id");
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 2]);
}

#[test]
fn test_merge_with_repeatable_overlapping_patterns() {
    let temp_dir = TempDir::new().unwrap();
    let input1 = temp_dir.path().join("alpha.arrow");
    let input2 = temp_dir.path().join("shared.arrow");
    let input3 = temp_dir.path().join("zeta.arrow");
    let output = temp_dir.path().join("merged.arrow");

    TestFile::write_arrow_batch(&input1, &TestBatch::simple_with(&[1], &["a"]));
    TestFile::write_arrow_batch(&input2, &TestBatch::simple_with(&[2], &["b"]));
    TestFile::write_arrow_batch(&input3, &TestBatch::simple_with(&[3], &["c"]));

    let first_pattern = temp_dir.path().join("a*.arrow");
    let second_pattern = temp_dir.path().join("*.arrow");
    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from-pattern",
            first_pattern.to_str().unwrap(),
            "--from-pattern",
            second_pattern.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    let mut ids = TestExtract::i32_all(&batches, "id");
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 1, 2, 3]);
}

#[test]
fn test_merge_combines_exact_and_pattern_inputs_without_cross_deduplication() {
    let temp_dir = TempDir::new().unwrap();
    let alpha = temp_dir.path().join("alpha.arrow");
    let shared = temp_dir.path().join("shared.arrow");
    let zeta = temp_dir.path().join("zeta.arrow");
    let output = temp_dir.path().join("merged.arrow");

    TestFile::write_arrow_batch(&alpha, &TestBatch::simple_with(&[1], &["a"]));
    TestFile::write_arrow_batch(&shared, &TestBatch::simple_with(&[2], &["b"]));
    TestFile::write_arrow_batch(&zeta, &TestBatch::simple_with(&[3], &["c"]));

    let first_pattern = temp_dir.path().join("a*.arrow");
    let second_pattern = temp_dir.path().join("*.arrow");
    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            shared.to_str().unwrap(),
            "--from-pattern",
            first_pattern.to_str().unwrap(),
            "--from-pattern",
            second_pattern.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    let mut ids = TestExtract::i32_all(&batches, "id");
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 1, 2, 2, 3]);
}

#[test]
fn test_partition() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output_template = temp_dir.path().join("{{name}}.arrow");

    let batch = TestBatch::simple_with(&[1, 2, 3, 4, 5], &["x", "y", "x", "y", "z"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to-many",
            output_template.to_str().unwrap(),
            "--by",
            "name",
        ])
        .assert()
        .success();

    let output_x = temp_dir.path().join("x.arrow");
    let batches_x = TestFile::read_arrow(&output_x);
    assert_eq!(TestExtract::i32_all(&batches_x, "id"), vec![1, 3]);
    assert_eq!(TestExtract::string_all(&batches_x, "name"), vec!["x", "x"]);

    let output_y = temp_dir.path().join("y.arrow");
    let batches_y = TestFile::read_arrow(&output_y);
    assert_eq!(TestExtract::i32_all(&batches_y, "id"), vec![2, 4]);
    assert_eq!(TestExtract::string_all(&batches_y, "name"), vec!["y", "y"]);

    let output_z = temp_dir.path().join("z.arrow");
    let batches_z = TestFile::read_arrow(&output_z);
    assert_eq!(TestExtract::i32_all(&batches_z, "id"), vec![5]);
}

#[test]
fn test_partition_to_parquet() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output_template = temp_dir.path().join("category_{{name}}.parquet");

    let batch = TestBatch::simple_with(&[100, 200, 300], &["alpha", "beta", "alpha"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to-many",
            output_template.to_str().unwrap(),
            "--by",
            "name",
        ])
        .assert()
        .success();

    let output_alpha = temp_dir.path().join("category_alpha.parquet");
    let batches_alpha = TestFile::read_parquet(&output_alpha);
    assert_eq!(TestExtract::i32_all(&batches_alpha, "id"), vec![100, 300]);

    let output_beta = temp_dir.path().join("category_beta.parquet");
    let batches_beta = TestFile::read_parquet(&output_beta);
    assert_eq!(TestExtract::i32_all(&batches_beta, "id"), vec![200]);
}

#[test]
fn test_nosort_multi_partition_to_vortex_round_trips_every_output() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output_template = temp_dir.path().join("{{name}}.vortex");
    let batch = TestBatch::simple_with(
        &[1, 2, 3, 4, 5, 6],
        &["alpha", "beta", "alpha", "beta", "gamma", "alpha"],
    );
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to-many",
            output_template.to_str().unwrap(),
            "--by",
            "name",
            "--partition-strategy",
            "nosort-multi",
            "--vortex-record-batch-size",
            "2",
        ])
        .assert()
        .success();

    for (name, expected_ids) in [
        ("alpha", vec![1, 3, 6]),
        ("beta", vec![2, 4]),
        ("gamma", vec![5]),
    ] {
        let vortex = temp_dir.path().join(format!("{name}.vortex"));
        let arrow = temp_dir.path().join(format!("{name}.arrow"));
        cargo::cargo_bin_cmd!("silk-chiffon")
            .args([
                "transform",
                "--from",
                vortex.to_str().unwrap(),
                "--to",
                arrow.to_str().unwrap(),
            ])
            .assert()
            .success();
        assert_eq!(
            TestExtract::i32_all(&TestFile::read_arrow(&arrow), "id"),
            expected_ids
        );
    }
}

#[test]
fn test_merge_and_partition() {
    let temp_dir = TempDir::new().unwrap();
    let input1 = temp_dir.path().join("input1.arrow");
    let input2 = temp_dir.path().join("input2.arrow");
    let output_template = temp_dir.path().join("{{name}}.parquet");

    let batch1 = TestBatch::simple_with(&[1, 2, 3], &["a", "b", "a"]);
    let batch2 = TestBatch::simple_with(&[4, 5, 6], &["b", "c", "c"]);
    TestFile::write_arrow_batch(&input1, &batch1);
    TestFile::write_arrow_batch(&input2, &batch2);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input1.to_str().unwrap(),
            "--from",
            input2.to_str().unwrap(),
            "--to-many",
            output_template.to_str().unwrap(),
            "--by",
            "name",
        ])
        .assert()
        .success();

    let output_a = temp_dir.path().join("a.parquet");
    assert_eq!(
        TestExtract::i32_all(&TestFile::read_parquet(&output_a), "id"),
        vec![1, 3]
    );

    let output_b = temp_dir.path().join("b.parquet");
    assert_eq!(
        TestExtract::i32_all(&TestFile::read_parquet(&output_b), "id"),
        vec![2, 4]
    );

    let output_c = temp_dir.path().join("c.parquet");
    assert_eq!(
        TestExtract::i32_all(&TestFile::read_parquet(&output_c), "id"),
        vec![5, 6]
    );
}

#[test]
fn test_sort_ascending() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[5, 2, 8, 1, 3], &["e", "b", "h", "a", "c"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--sort-by",
            "id",
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    assert_eq!(TestExtract::i32_all(&batches, "id"), vec![1, 2, 3, 5, 8]);
}

#[test]
fn test_sort_descending() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[5, 2, 8, 1, 3], &["e", "b", "h", "a", "c"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--sort-by",
            "id:desc",
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    assert_eq!(TestExtract::i32_all(&batches, "id"), vec![8, 5, 3, 2, 1]);
}

#[test]
fn test_sort_by_name() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[5, 2, 8, 1, 3], &["zebra", "bear", "ant", "dog", "cat"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--sort-by",
            "name",
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    assert_eq!(
        TestExtract::string_all(&batches, "name"),
        vec!["ant", "bear", "cat", "dog", "zebra"]
    );
}

#[test]
fn test_query_filter() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[1, 2, 3, 4, 5], &["a", "b", "c", "d", "e"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--query",
            "SELECT * FROM data WHERE id > 2 AND id < 5",
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    assert_eq!(TestExtract::i32_all(&batches, "id"), vec![3, 4]);
    assert_eq!(TestExtract::string_all(&batches, "name"), vec!["c", "d"]);
}

#[test]
fn test_farm_fingerprint_binary_keys() {
    use arrow::array::{ArrayRef, AsArray, BinaryDictionaryBuilder, FixedSizeBinaryArray};
    use arrow::datatypes::{Int32Type, Int64Type};

    let mut dictionary = BinaryDictionaryBuilder::<Int32Type>::new();
    dictionary.append([0xff, 0x00]).unwrap();
    dictionary.append_null();
    let fixed = FixedSizeBinaryArray::try_from_iter([[0xff, 0x00], *b"ab"].into_iter()).unwrap();
    let batch = RecordBatch::try_from_iter([
        ("dict_key", Arc::new(dictionary.finish()) as ArrayRef),
        ("fixed_key", Arc::new(fixed)),
    ])
    .unwrap();
    let dir = TempDir::new().unwrap();
    TestFile::write_arrow_batch(&dir.path().join("input.arrow"), &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .current_dir(dir.path())
        .args([
            "transform",
            "--from",
            "input.arrow",
            "--to",
            "output.arrow",
            "--query",
            "SELECT farm_fingerprint(dict_key), farm_fingerprint(fixed_key), \
                    farm_fingerprint(NULL) FROM data",
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&dir.path().join("output.arrow"));
    let batch = &batches[0];
    // Google Fingerprint64 for [0xff, 0x00] and b"ab", as signed integers.
    let binary_hash = 220_203_550_205_093_463;
    let ab_hash = -6_157_143_815_960_550_114;
    assert_eq!(
        batch.column(0).as_primitive::<Int64Type>(),
        &Int64Array::from(vec![Some(binary_hash), None])
    );
    assert_eq!(
        batch.column(1).as_primitive::<Int64Type>(),
        &Int64Array::from(vec![binary_hash, ab_hash])
    );
    assert_eq!(batch.column(2).null_count(), 2);
}

#[test]
fn farm_fingerprint_run_end_encoded_binary() {
    use arrow::array::{ArrayRef, AsArray, BinaryArray, RunArray};
    use arrow::datatypes::{Int32Type, Int64Type};

    let values = BinaryArray::from(vec![Some(&[0xff, 0x00][..]), None, Some(b"ab")]);
    let runs = RunArray::<Int32Type>::try_new(&Int32Array::from(vec![3, 6, 9]), &values).unwrap();
    let batch = RecordBatch::try_from_iter([("key", Arc::new(runs) as ArrayRef)]).unwrap();
    let dir = TempDir::new().unwrap();
    TestFile::write_arrow_batch(&dir.path().join("input.arrow"), &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .current_dir(dir.path())
        .args([
            "transform",
            "--from",
            "input.arrow",
            "--to",
            "output.arrow",
            "--query",
            "SELECT farm_fingerprint(key) AS hash FROM data",
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&dir.path().join("output.arrow"));
    let hashes = batches[0].column(0).as_primitive::<Int64Type>();
    let binary_hash = 220_203_550_205_093_463;
    let ab_hash = -6_157_143_815_960_550_114;
    let expected: Vec<_> = [Some(binary_hash), None, Some(ab_hash)]
        .into_iter()
        .flat_map(|value| std::iter::repeat_n(value, 3))
        .collect();
    assert_eq!(hashes, &Int64Array::from(expected));
}

#[test]
fn test_query_projection() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[1, 2, 3], &["a", "b", "c"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--query",
            "SELECT name FROM data",
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    assert_eq!(batches[0].num_columns(), 1);
    assert_eq!(
        TestExtract::string_all(&batches, "name"),
        vec!["a", "b", "c"]
    );
}

#[test]
fn test_query_and_sort() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[5, 2, 8, 1, 3], &["e", "b", "h", "a", "c"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--query",
            "SELECT * FROM data WHERE id <= 5",
            "--sort-by",
            "id:desc",
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    assert_eq!(TestExtract::i32_all(&batches, "id"), vec![5, 3, 2, 1]);
}

#[test]
fn test_query_and_partition() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output_template = temp_dir.path().join("{{name}}.arrow");

    let batch = TestBatch::simple_with(&[1, 2, 3, 4, 5, 6], &["a", "b", "a", "b", "c", "c"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to-many",
            output_template.to_str().unwrap(),
            "--by",
            "name",
            "--query",
            "SELECT * FROM data WHERE id >= 3",
        ])
        .assert()
        .success();

    let output_a = temp_dir.path().join("a.arrow");
    assert_eq!(
        TestExtract::i32_all(&TestFile::read_arrow(&output_a), "id"),
        vec![3]
    );

    let output_b = temp_dir.path().join("b.arrow");
    assert_eq!(
        TestExtract::i32_all(&TestFile::read_arrow(&output_b), "id"),
        vec![4]
    );

    let output_c = temp_dir.path().join("c.arrow");
    assert_eq!(
        TestExtract::i32_all(&TestFile::read_arrow(&output_c), "id"),
        vec![5, 6]
    );
}

#[test]
fn test_merge_and_sort() {
    let temp_dir = TempDir::new().unwrap();
    let input1 = temp_dir.path().join("input1.arrow");
    let input2 = temp_dir.path().join("input2.arrow");
    let output = temp_dir.path().join("output.arrow");

    let batch1 = TestBatch::simple_with(&[5, 2], &["e", "b"]);
    let batch2 = TestBatch::simple_with(&[8, 1, 3], &["h", "a", "c"]);
    TestFile::write_arrow_batch(&input1, &batch1);
    TestFile::write_arrow_batch(&input2, &batch2);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input1.to_str().unwrap(),
            "--from",
            input2.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--sort-by",
            "id",
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    assert_eq!(TestExtract::i32_all(&batches, "id"), vec![1, 2, 3, 5, 8]);
}

#[test]
fn test_list_outputs_text() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output_template = temp_dir.path().join("{{name}}.arrow");

    let batch = TestBatch::simple_with(&[1, 2, 3], &["x", "y", "x"]);
    TestFile::write_arrow_batch(&input, &batch);

    let output = cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to-many",
            output_template.to_str().unwrap(),
            "--by",
            "name",
            "--output-format",
            "text",
            "--list-outputs",
        ])
        .output()
        .unwrap();

    assert!(output.status.success());

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("x.arrow"));
    assert!(stdout.contains("y.arrow"));
    assert!(stdout.contains("Bytes Written"));

    let output_x = temp_dir.path().join("x.arrow");
    assert_eq!(count_rows(&TestFile::read_arrow(&output_x)), 2);
}

#[test]
fn test_list_outputs_json() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output_template = temp_dir.path().join("{{name}}.arrow");

    let batch = TestBatch::simple_with(&[1, 2], &["a", "b"]);
    TestFile::write_arrow_batch(&input, &batch);

    let output = cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to-many",
            output_template.to_str().unwrap(),
            "--by",
            "name",
            "--output-format",
            "json",
            "--list-outputs",
        ])
        .output()
        .unwrap();

    assert!(output.status.success());

    let stdout = String::from_utf8_lossy(&output.stdout);
    let files: Vec<serde_json::Value> = serde_json::from_str(&stdout).unwrap();

    // should have 2 output files (one for "a", one for "b")
    assert_eq!(files.len(), 2);

    // Each completed output reports locations, rows, bytes, and partition fields.
    for file in &files {
        assert!(file.get("durable_locations").is_some());
        assert!(file.get("rows_written").is_some());
        assert!(file.get("bytes_written").is_some());
        assert!(file.get("hashes").is_none());
        assert!(file.get("partition_fields").is_some());
        assert!(file.get("path").is_none());
        assert!(file.get("row_count").is_none());
        assert!(file.get("partition_values").is_none());

        let partition_values = file.get("partition_fields").unwrap().as_array().unwrap();
        assert_eq!(partition_values.len(), 1);
        assert_eq!(partition_values[0].get("field").unwrap(), "name");
    }
}

#[test]
fn partitioned_schema_report_matches_the_written_parquet() {
    use arrow::array::Date64Array;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use std::fs::File;

    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output_template = temp_dir.path().join("{{region}}.data");
    let report_path = temp_dir.path().join("report.json");
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("region", DataType::Utf8, false),
            Field::new("id", DataType::Int32, false),
            Field::new("note", DataType::Utf8, true),
            Field::new("day", DataType::Date64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["east", "west"])),
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec![Some("present"), None])),
            Arc::new(Date64Array::from(vec![0, 86_400_000])),
        ],
    )
    .unwrap();
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to-many",
            output_template.to_str().unwrap(),
            "--by",
            "region",
            "--exclude-columns",
            "region",
            "--file-format",
            "parquet",
            "--output-format",
            "json",
            "--list-outputs",
            "--list-schema",
            "--list-outputs-file",
            report_path.to_str().unwrap(),
            "--output-hash",
            "sha256",
        ])
        .assert()
        .success();

    let report: serde_json::Value =
        serde_json::from_reader(File::open(&report_path).unwrap()).unwrap();
    assert_eq!(
        report["schema"],
        serde_json::json!({
            "fields": [
                {"name": "id", "data_type": "Int32", "nullable": false},
                {"name": "note", "data_type": "Utf8", "nullable": true},
                {"name": "day", "data_type": "Date32", "nullable": false},
            ],
        })
    );
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("note", DataType::Utf8, true),
        Field::new("day", DataType::Date32, false),
    ]);
    let files = report["outputs"].as_array().unwrap();
    assert_eq!(files.len(), 2);
    for (file, region) in files.iter().zip(["east", "west"]) {
        assert_eq!(file["partition_fields"][0]["value"], region);
        assert!(file["hashes"]["sha256"].is_string());
        let parquet = File::open(temp_dir.path().join(format!("{region}.data"))).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(parquet).unwrap();
        assert_eq!(reader.schema().as_ref(), &schema);
    }
}

#[test]
fn empty_partitioned_schema_report_still_has_the_projected_schema() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output_template = temp_dir.path().join("{{name}}.arrow");
    TestFile::write_arrow_empty(&input, &TestBatch::simple_schema());

    let output = cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to-many",
            output_template.to_str().unwrap(),
            "--by",
            "name",
            "--exclude-columns",
            "name",
            "--output-format",
            "json",
            "--list-schema",
            "--list-outputs",
        ])
        .assert()
        .success();

    let report: serde_json::Value = serde_json::from_slice(&output.get_output().stdout).unwrap();
    assert_eq!(report["outputs"], serde_json::json!([]));
    assert_eq!(
        report["schema"],
        serde_json::json!({"fields": [{"name": "id", "data_type": "Int32", "nullable": false}]}),
    );
}

#[test]
fn schema_listing_works_without_the_file_list() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let batch = TestBatch::simple();
    TestFile::write_arrow_batch(&input, &batch);

    for mode in ["json", "text"] {
        let path = temp_dir.path().join(format!("{mode}.arrow"));
        let output = cargo::cargo_bin_cmd!("silk-chiffon")
            .args([
                "transform",
                "--from",
                input.to_str().unwrap(),
                "--to",
                path.to_str().unwrap(),
                "--output-format",
                mode,
                "--list-schema",
            ])
            .assert()
            .success();

        let stdout = &output.get_output().stdout;
        if mode == "json" {
            let schema: serde_json::Value = serde_json::from_slice(stdout).unwrap();
            assert_eq!(
                schema,
                serde_json::json!({
                    "fields": [
                        {"name": "id", "data_type": "Int32", "nullable": false},
                        {"name": "name", "data_type": "Utf8", "nullable": false},
                    ],
                })
            );
        } else {
            let text = String::from_utf8_lossy(stdout);
            assert!(text.contains("Nullable"));
            assert!(text.contains("Int32"));
            assert!(!text.contains("Rows Written"));
        }
        assert_eq!(count_rows(&TestFile::read_arrow(&path)), batch.num_rows());
    }
}

#[test]
fn failed_schema_conversion_replaces_the_previous_listing() {
    use arrow::array::{ArrayRef, IntervalMonthDayNanoArray};
    use std::fs;

    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.vortex");
    let report = temp_dir.path().join("report.json");
    let interval: ArrayRef = Arc::new(IntervalMonthDayNanoArray::new_null(1));
    let batch = RecordBatch::try_from_iter([("duration", interval)]).unwrap();
    TestFile::write_arrow_batch(&input, &batch);
    fs::write(&report, r#"[{"rows_written":99}]"#).unwrap();

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--output-format",
            "json",
            "--list-outputs",
            "--list-schema",
            "--list-outputs-file",
            report.to_str().unwrap(),
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains("Interval(MonthDayNano)"));

    let report: serde_json::Value = serde_json::from_slice(&fs::read(report).unwrap()).unwrap();
    assert_eq!(report, serde_json::json!({"schema": null, "outputs": []}));
}

#[test]
fn test_list_outputs_json_reports_each_files_size_and_digests() {
    use md5::{Digest, Md5};

    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output_template = temp_dir.path().join("{{name}}.parquet");

    let batch = TestBatch::simple_with(&[1, 2, 3], &["a", "b", "a"]);
    TestFile::write_arrow_batch(&input, &batch);

    let output = cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to-many",
            output_template.to_str().unwrap(),
            "--by",
            "name",
            "--list-outputs",
            "json",
            "--output-hash",
            "md5,sha256",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let files: Vec<serde_json::Value> = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(files.len(), 2);
    for file in &files {
        let url = url::Url::parse(file["durable_locations"][0].as_str().unwrap()).unwrap();
        let bytes = std::fs::read(url.to_file_path().unwrap()).unwrap();
        let md5: String = Md5::digest(&bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();

        assert_eq!(file["bytes_written"], bytes.len());
        assert_eq!(file["hashes"]["md5"], md5);
        assert_eq!(file["hashes"]["sha256"].as_str().unwrap().len(), 64);
        assert_eq!(file["hashes"].as_object().unwrap().len(), 2);
    }
}

#[test]
fn test_list_outputs_json_reports_a_single_outputs_size_and_digests() {
    use md5::{Digest, Md5};

    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output_path = temp_dir.path().join("output.parquet");

    let batch = TestBatch::simple_with(&[1, 2, 3], &["a", "b", "a"]);
    TestFile::write_arrow_batch(&input, &batch);

    let output = cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output_path.to_str().unwrap(),
            "--list-outputs",
            "json",
            "--output-hash",
            "md5,crc32c",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let files: Vec<serde_json::Value> = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(files.len(), 1);
    let file = &files[0];
    let bytes = std::fs::read(&output_path).unwrap();
    let md5: String = Md5::digest(&bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();

    assert_eq!(
        file["durable_locations"][0],
        url::Url::from_file_path(&output_path).unwrap().as_str()
    );
    assert_eq!(file["rows_written"], 3);
    assert_eq!(file["bytes_written"], bytes.len());
    assert_eq!(file["hashes"]["md5"], md5);
    assert_eq!(file["hashes"]["crc32c"].as_str().unwrap().len(), 8);
    assert_eq!(file["hashes"].as_object().unwrap().len(), 2);
    assert_eq!(file["partition_fields"], serde_json::json!([]));
}

#[test]
fn test_list_outputs_file_refuses_to_replace_an_output() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output_path = temp_dir.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[1, 2, 3], &["a", "b", "a"]);
    TestFile::write_arrow_batch(&input, &batch);

    let output = cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output_path.to_str().unwrap(),
            "--list-outputs",
            "json",
            "--list-outputs-file",
            output_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("is an output of this transform"),
        "{stderr}"
    );
    assert_eq!(count_rows(&TestFile::read_arrow(&output_path)), 3);
}

#[test]
fn test_empty_text_listing_empties_the_listing_file() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output_template = temp_dir.path().join("{{name}}.arrow");
    let listing = temp_dir.path().join("listing.txt");

    let batch = TestBatch::simple_with(&[1, 2, 3], &["a", "b", "a"]);
    TestFile::write_arrow_batch(&input, &batch);
    std::fs::write(&listing, "a listing from an earlier run").unwrap();

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to-many",
            output_template.to_str().unwrap(),
            "--by",
            "name",
            "--query",
            "SELECT * FROM data WHERE id > 100",
            "--list-outputs",
            "text",
            "--list-outputs-file",
            listing.to_str().unwrap(),
        ])
        .assert()
        .success();

    assert_eq!(std::fs::read_to_string(&listing).unwrap(), "");
}

#[test]
fn test_empty_query_result() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[1, 2, 3], &["a", "b", "c"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--query",
            "SELECT * FROM data WHERE id > 100",
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    assert_eq!(count_rows(&batches), 0);
}

#[test]
fn test_single_row() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.parquet");

    let batch = TestBatch::simple_with(&[42], &["single"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
        ])
        .assert()
        .success();

    let batches = TestFile::read_parquet(&output);
    assert_eq!(TestExtract::i32_all(&batches, "id"), vec![42]);
}

#[tokio::test]
async fn test_arrow_to_vortex() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("input.arrow");
    let output = temp.path().join("output.vortex");

    let batch = TestBatch::simple_with(&[1, 2, 3], &["Alice", "Bob", "Charlie"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
        ])
        .assert()
        .success();

    assert!(output.exists());
    assert!(output.metadata().unwrap().len() > 0);
}

#[tokio::test]
async fn test_vortex_to_arrow() {
    let temp = TempDir::new().unwrap();
    let arrow1 = temp.path().join("input.arrow");
    let vortex = temp.path().join("intermediate.vortex");
    let arrow2 = temp.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[1, 2, 3], &["Alice", "Bob", "Charlie"]);
    TestFile::write_arrow_batch(&arrow1, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            arrow1.to_str().unwrap(),
            "--to",
            vortex.to_str().unwrap(),
        ])
        .assert()
        .success();

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            vortex.to_str().unwrap(),
            "--to",
            arrow2.to_str().unwrap(),
        ])
        .assert()
        .success();

    let result_batches = TestFile::read_arrow(&arrow2);
    assert_eq!(result_batches.len(), 1);
    assert_eq!(result_batches[0].num_rows(), 3);
    assert_eq!(result_batches[0].num_columns(), 2);
}

#[tokio::test]
async fn test_vortex_round_trip() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("input.arrow");
    let vortex_file = temp.path().join("data.vortex");
    let output = temp.path().join("output.arrow");

    let batches = vec![
        TestBatch::simple_with(&[1, 2], &["Alice", "Bob"]),
        TestBatch::simple_with(&[3, 4], &["Charlie", "Diana"]),
        TestBatch::simple_with(&[5], &["Eve"]),
    ];
    TestFile::write_arrow(&input, &batches);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            vortex_file.to_str().unwrap(),
        ])
        .assert()
        .success();

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            vortex_file.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
        ])
        .assert()
        .success();

    let result_batches = TestFile::read_arrow(&output);
    let total_rows: usize = result_batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 5);
}

#[tokio::test]
async fn test_vortex_with_query() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("input.arrow");
    let vortex_file = temp.path().join("data.vortex");
    let output = temp.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[1, 2, 3, 4, 5], &["A", "B", "C", "D", "E"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            vortex_file.to_str().unwrap(),
        ])
        .assert()
        .success();

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            vortex_file.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--query",
            "SELECT * FROM data WHERE id > 2",
        ])
        .assert()
        .success();

    let result_batches = TestFile::read_arrow(&output);
    let total_rows: usize = result_batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 3);
}

#[tokio::test]
async fn test_vortex_with_sort() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("input.arrow");
    let vortex_file = temp.path().join("data.vortex");
    let output = temp.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[3, 1, 2], &["C", "A", "B"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            vortex_file.to_str().unwrap(),
        ])
        .assert()
        .success();

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            vortex_file.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--sort-by",
            "id",
        ])
        .assert()
        .success();

    let result_batches = TestFile::read_arrow(&output);
    assert_eq!(result_batches.len(), 1);
    let id_array = result_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(id_array.value(0), 1);
    assert_eq!(id_array.value(1), 2);
    assert_eq!(id_array.value(2), 3);
}

#[tokio::test]
async fn test_vortex_with_batch_size() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("input.arrow");
    let output = temp.path().join("output.vortex");

    let batch = TestBatch::simple_with(&[1, 2, 3, 4, 5], &["A", "B", "C", "D", "E"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--vortex-record-batch-size",
            "2",
        ])
        .assert()
        .success();

    assert!(output.exists());
}

#[tokio::test]
async fn test_vortex_query_with_aggregates() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("input.arrow");
    let vortex_file = temp.path().join("data.vortex");
    let output = temp.path().join("output.arrow");

    let schema = Arc::new(Schema::new(vec![
        Field::new("category", DataType::Utf8, false),
        Field::new("amount", DataType::Int32, false),
    ]));

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["A", "B", "A", "B", "A"])),
            Arc::new(Int32Array::from(vec![100, 200, 150, 250, 50])),
        ],
    )
    .unwrap();
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            vortex_file.to_str().unwrap(),
        ])
        .assert()
        .success();

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            vortex_file.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--query",
            "SELECT category, SUM(amount) as total FROM data GROUP BY category ORDER BY category",
        ])
        .assert()
        .success();

    let result_batches = TestFile::read_arrow(&output);
    assert_eq!(result_batches.len(), 1);
    assert_eq!(result_batches[0].num_rows(), 2);
    assert_eq!(result_batches[0].num_columns(), 2);
}

#[tokio::test]
async fn test_vortex_query_with_filter_and_projection() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("input.arrow");
    let vortex_file = temp.path().join("data.vortex");
    let output = temp.path().join("output.arrow");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("age", DataType::Int32, false),
    ]));

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(StringArray::from(vec![
                "Alice", "Bob", "Charlie", "Diana", "Eve",
            ])),
            Arc::new(Int32Array::from(vec![25, 30, 35, 28, 32])),
        ],
    )
    .unwrap();
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            vortex_file.to_str().unwrap(),
        ])
        .assert()
        .success();

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            vortex_file.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--query",
            "SELECT name, age FROM data WHERE age > 30",
        ])
        .assert()
        .success();

    let result_batches = TestFile::read_arrow(&output);
    assert_eq!(result_batches.len(), 1);
    assert_eq!(result_batches[0].num_rows(), 2);
    assert_eq!(result_batches[0].num_columns(), 2);
}

#[tokio::test]
async fn test_vortex_query_with_scalar_functions() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("input.arrow");
    let vortex_file = temp.path().join("data.vortex");
    let output = temp.path().join("output.arrow");

    let schema = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("value", DataType::Int32, false),
    ]));

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["alice", "bob", "charlie"])),
            Arc::new(Int32Array::from(vec![10, 20, 30])),
        ],
    )
    .unwrap();
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            vortex_file.to_str().unwrap(),
        ])
        .assert()
        .success();

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            vortex_file.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--query",
            "SELECT UPPER(name) as upper_name, value * 2 as doubled FROM data",
        ])
        .assert()
        .success();

    let result_batches = TestFile::read_arrow(&output);
    assert_eq!(result_batches.len(), 1);
    assert_eq!(result_batches[0].num_rows(), 3);
    assert_eq!(result_batches[0].num_columns(), 2);
}

#[tokio::test]
async fn test_vortex_query_with_count_and_avg() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("input.arrow");
    let vortex_file = temp.path().join("data.vortex");
    let output = temp.path().join("output.arrow");

    let schema = Arc::new(Schema::new(vec![
        Field::new("department", DataType::Utf8, false),
        Field::new("salary", DataType::Int32, false),
    ]));

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![
                "Engineering",
                "Engineering",
                "Sales",
                "Sales",
                "Sales",
            ])),
            Arc::new(Int32Array::from(vec![100000, 120000, 80000, 90000, 85000])),
        ],
    )
    .unwrap();
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            vortex_file.to_str().unwrap(),
        ])
        .assert()
        .success();

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            vortex_file.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--query",
            "SELECT department, COUNT(*) as count, AVG(salary) as avg_salary FROM data GROUP BY department ORDER BY department",
        ])
        .assert()
        .success();

    let result_batches = TestFile::read_arrow(&output);
    assert_eq!(result_batches.len(), 1);
    assert_eq!(result_batches[0].num_rows(), 2);
    assert_eq!(result_batches[0].num_columns(), 3);
}

#[tokio::test]
async fn test_parquet_row_order_preserved() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("input.arrow");
    let output = temp.path().join("output.parquet");

    // create schema with row_id for tracking order
    let schema = Arc::new(Schema::new(vec![
        Field::new("row_id", DataType::Int64, false),
        Field::new("value", DataType::Int32, false),
        Field::new("name", DataType::Utf8, false),
    ]));

    let num_batches = 10;
    let rows_per_batch = 50_000;
    let total_rows = num_batches * rows_per_batch;

    let mut batches = Vec::new();
    for batch_idx in 0..num_batches {
        let start = batch_idx * rows_per_batch;
        let row_ids: Vec<i64> = (start..start + rows_per_batch).map(i64::from).collect();
        let values: Vec<i32> = row_ids.iter().map(|&id| (id * 7 % 1000) as i32).collect();
        let names: Vec<String> = row_ids.iter().map(|&id| format!("row_{:06}", id)).collect();

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(row_ids)),
                Arc::new(Int32Array::from(values)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .unwrap();
        batches.push(batch);
    }

    TestFile::write_arrow(&input, &batches);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--parquet-row-group-size",
            "100000",
        ])
        .assert()
        .success();

    // use DataFusion to verify row order
    let ctx = SessionContext::new();

    ctx.register_parquet(
        "output",
        output.to_str().unwrap(),
        ParquetReadOptions::default(),
    )
    .await
    .unwrap();

    let count_df = ctx.sql("SELECT COUNT(*) as cnt FROM output").await.unwrap();
    let count_batches = count_df.collect().await.unwrap();
    let count = count_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(count, i64::from(total_rows), "row count mismatch");

    // verify each row is in the correct position by checking row_id matches expected sequence
    // we do this by adding a row number and comparing
    let verify_df = ctx
        .sql(
            "WITH numbered AS (
                SELECT row_id, ROW_NUMBER() OVER (ORDER BY row_id) - 1 as expected_pos
                FROM output
            )
            SELECT COUNT(*) as mismatches
            FROM numbered
            WHERE row_id != expected_pos",
        )
        .await
        .unwrap();

    let verify_batches = verify_df.collect().await.unwrap();
    let mismatches = verify_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(mismatches, 0, "found rows out of order");

    let value_check_df = ctx
        .sql(
            "SELECT COUNT(*) as bad_values
            FROM output
            WHERE value != CAST((row_id * 7) % 1000 AS INT)",
        )
        .await
        .unwrap();

    let value_batches = value_check_df.collect().await.unwrap();
    let bad_values = value_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(bad_values, 0, "found rows with incorrect values");

    let name_check_df = ctx
        .sql(
            "SELECT COUNT(*) as bad_names
            FROM output
            WHERE name != CONCAT('row_', LPAD(CAST(row_id AS VARCHAR), 6, '0'))",
        )
        .await
        .unwrap();

    let name_batches = name_check_df.collect().await.unwrap();
    let bad_names = name_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(bad_names, 0, "found rows with incorrect names");
}

#[test]
fn test_non_spillable_reserve_percentage_with_sort() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[5, 2, 8, 1, 3], &["e", "b", "h", "a", "c"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--sort-by",
            "id",
            "--non-spillable-reserve",
            "10%",
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    assert_eq!(TestExtract::i32_all(&batches, "id"), vec![1, 2, 3, 5, 8]);
}

#[test]
fn test_non_spillable_reserve_fixed_bytes() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.parquet");

    let batch = TestBatch::simple_with(&[3, 1, 2], &["c", "a", "b"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--non-spillable-reserve",
            "50MB",
        ])
        .assert()
        .success();

    let batches = TestFile::read_parquet(&output);
    assert_eq!(count_rows(&batches), 3);
}

#[test]
fn test_max_spill_size_stops_a_spilling_sort() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    // the sort buffers about 14 MiB for these rows; a 12 MB budget gives it a
    // 7.2 MB pool, so it writes a run once it holds its 8 MiB minimum
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let batches: Vec<RecordBatch> = (0..40)
        .rev()
        .map(|chunk| {
            let ids: Vec<i32> = (chunk * 8192..(chunk + 1) * 8192).rev().collect();
            let payloads: Vec<String> = ids.iter().map(|id| format!("{id:020}")).collect();
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(StringArray::from(payloads)),
                ],
            )
            .unwrap()
        })
        .collect();
    TestFile::write_arrow(&input, &batches);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--sort-by",
            "id",
            "--sort-engine",
            "parallel",
            "--target-partitions",
            "1",
            "--memory-budget",
            "12MB",
            "--spill-path",
            temp_dir.path().to_str().unwrap(),
            "--max-spill-size",
            "1KB",
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains(
            "spilling exceeded the 1000 B disk limit; raise it with --max-spill-size",
        ));
}

/// Rows with only fixed-width columns are spilled as records, by the sort's
/// own writer, which has to honor the limit too.
#[test]
fn test_max_spill_size_stops_a_spilling_sort_of_fixed_width_rows() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("value", DataType::Int64, false),
    ]));
    // about 16 MiB of records against a 7.2 MB pool
    let batches: Vec<RecordBatch> = (0..120)
        .rev()
        .map(|chunk| {
            let ids: Vec<i32> = (chunk * 8192..(chunk + 1) * 8192).rev().collect();
            let values: Vec<i64> = ids.iter().map(|id| i64::from(*id) * 3).collect();
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(arrow::array::Int64Array::from(values)),
                ],
            )
            .unwrap()
        })
        .collect();
    TestFile::write_arrow(&input, &batches);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--sort-by",
            "id",
            "--sort-engine",
            "parallel",
            "--target-partitions",
            "1",
            "--memory-budget",
            "12MB",
            "--spill-path",
            temp_dir.path().to_str().unwrap(),
            "--max-spill-size",
            "1KB",
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains(
            "spilling exceeded the 1000 B disk limit; raise it with --max-spill-size",
        ));
}

/// Rows that do not fit the memory budget, in descending order across four
/// input partitions' worth of batches.
fn write_spilling_sort_input(path: &std::path::Path) -> usize {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let batches: Vec<RecordBatch> = (0..120)
        .rev()
        .map(|chunk| {
            let ids: Vec<i32> = (chunk * 8192..(chunk + 1) * 8192).rev().collect();
            let payloads: Vec<String> = ids.iter().map(|id| format!("{id:020}")).collect();
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(StringArray::from(payloads)),
                ],
            )
            .unwrap()
        })
        .collect();
    TestFile::write_arrow(path, &batches);
    120 * 8192
}

#[test]
fn test_a_sort_larger_than_the_memory_budget_spills_and_stays_sorted() {
    use predicates::prelude::*;

    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");
    let rows = write_spilling_sort_input(&input);

    // the rows need about 43 MiB in a 12 MB pool. The four input readers
    // cannot spill and take about 2.7 MB, more than the pool's default
    // reserve, which it keeps free beside what they hold
    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--sort-by",
            "id",
            "--sort-engine",
            "parallel",
            "--target-partitions",
            "4",
            "--memory-budget",
            "16MB",
            "--spill-path",
            temp_dir.path().to_str().unwrap(),
            "--explain-analyze",
        ])
        .assert()
        .success()
        // the report shows the sort wrote to disk
        .stderr(predicate::str::is_match("ParallelSortExec.*spilled_runs=[1-9]").unwrap());

    let ids = TestExtract::i32_all(&TestFile::read_arrow(&output), "id");
    assert_eq!(ids.len(), rows);
    assert!(ids.iter().copied().eq(0..i32::try_from(rows).unwrap()));
}

#[test]
fn test_the_datafusion_sort_engine_sorts_the_same_rows() {
    use predicates::prelude::*;

    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[5, 2, 8, 1, 3], &["e", "b", "h", "a", "c"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--sort-by",
            "id",
            "--sort-engine",
            "datafusion",
            "--explain-analyze",
        ])
        .assert()
        .success()
        .stderr(
            predicate::str::contains("SortExec")
                .and(predicate::str::contains("ParallelSortExec").not()),
        );

    let batches = TestFile::read_arrow(&output);
    assert_eq!(TestExtract::i32_all(&batches, "id"), vec![1, 2, 3, 5, 8]);
}

/// `--sort-by` reads a name as DataFusion reads an identifier, folding case
/// unless it is quoted, and takes a name that is a column exactly as it is.
#[test]
fn test_sort_by_reads_names_as_identifiers_and_exact_names_as_they_are() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let batch = TestBatch::simple_with(&[5, 2, 8, 1, 3], &["e", "b", "h", "a", "c"]);
    TestFile::write_arrow_batch(&input, &batch);

    for (engine, name) in [
        ("parallel", "ID"),
        ("datafusion", "ID"),
        ("parallel", "\"id\""),
        ("parallel", "id"),
    ] {
        let output = temp_dir
            .path()
            .join(format!("{engine}-{}.arrow", name.len()));
        cargo::cargo_bin_cmd!("silk-chiffon")
            .args([
                "transform",
                "--from",
                input.to_str().unwrap(),
                "--to",
                output.to_str().unwrap(),
                "--sort-by",
                name,
                "--sort-engine",
                engine,
                "--overwrite",
            ])
            .assert()
            .success();
        let batches = TestFile::read_arrow(&output);
        assert_eq!(
            TestExtract::i32_all(&batches, "id"),
            vec![1, 2, 3, 5, 8],
            "{engine} {name}"
        );
    }
}

/// A name that is a column exactly is taken as it is, where folding it would
/// name no column.
#[test]
fn test_sort_by_takes_an_exact_mixed_case_name() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");
    let schema = Arc::new(Schema::new(vec![Field::new(
        "UserId",
        DataType::Int32,
        false,
    )]));
    let batch =
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![3, 1, 2]))]).unwrap();
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--sort-by",
            "UserId",
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    assert_eq!(TestExtract::i32_all(&batches, "UserId"), vec![1, 2, 3]);
}

/// The sort finds its columns by name, so after a self-join `b.id` would sort
/// by the first `id`, which is `a.id`.
#[test]
fn test_sort_by_refuses_a_name_that_several_columns_share() {
    use predicates::prelude::*;

    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");
    TestFile::write_arrow_batch(&input, &TestBatch::simple_with(&[2, 1], &["two", "one"]));

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--query",
            "SELECT * FROM data AS a CROSS JOIN data AS b",
            "--sort-by",
            "b.id",
        ])
        .assert()
        .failure()
        .stderr(
            predicate::str::contains(r#"--sort-by "b.id" is ambiguous"#)
                .and(predicate::str::contains("SELECT b.id AS b_id")),
        );
}

#[test]
fn test_spill_merge_fan_in_merges_in_several_passes() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    // ~18 MiB of rows against a 32 MB budget spills several runs, so a fan-in of 2
    // forces intermediate merge passes
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let chunks = 80;
    let batches: Vec<RecordBatch> = (0..chunks)
        .rev()
        .map(|chunk| {
            let ids: Vec<i32> = (chunk * 8192..(chunk + 1) * 8192).rev().collect();
            let payloads: Vec<String> = ids.iter().map(|id| format!("{id:020}")).collect();
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(StringArray::from(payloads)),
                ],
            )
            .unwrap()
        })
        .collect();
    TestFile::write_arrow(&input, &batches);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--sort-by",
            "id",
            // the limit is for DataFusion's merges: the default sort sizes its own
            "--sort-engine",
            "datafusion",
            "--target-partitions",
            "1",
            "--memory-budget",
            "32MB",
            "--spill-path",
            temp_dir.path().to_str().unwrap(),
            "--max-spill-merge-fan-in",
            "2",
        ])
        .assert()
        .success();

    let ids = TestExtract::i32_all(&TestFile::read_arrow(&output), "id");
    assert_eq!(ids, (0..chunks * 8192).collect::<Vec<_>>());
}

#[test]
fn test_cast_error_quoting_the_spill_config_key_is_not_rewritten() {
    use predicates::prelude::*;

    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[1], &["max_temp_directory_size"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--query",
            "SELECT CAST(name AS INT) AS n FROM data",
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains("Cast error"))
        .stderr(predicates::str::contains("spilling exceeded").not());
}

#[test]
fn test_memory_pool_top_consumers_flag() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output = temp_dir.path().join("output.arrow");

    let batch = TestBatch::simple_with(&[1, 2, 3], &["a", "b", "c"]);
    TestFile::write_arrow_batch(&input, &batch);

    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to",
            output.to_str().unwrap(),
            "--non-spillable-reserve",
            "15",
            "--memory-pool-top-consumers",
            "0",
        ])
        .assert()
        .success();

    let batches = TestFile::read_arrow(&output);
    assert_eq!(count_rows(&batches), 3);
}

#[test]
fn test_nosort_evict_partitioned_output() {
    let temp_dir = TempDir::new().unwrap();
    let input = temp_dir.path().join("input.arrow");
    let output_dir = temp_dir.path().join("output");
    std::fs::create_dir_all(&output_dir).unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("category", DataType::Utf8, false),
        Field::new("value", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["a", "b", "c", "a", "b"])),
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
        ],
    )
    .unwrap();
    TestFile::write_arrow_batch(&input, &batch);

    let template = output_dir.join("{{category}}_{{file_number}}.parquet");
    cargo::cargo_bin_cmd!("silk-chiffon")
        .args([
            "transform",
            "--from",
            input.to_str().unwrap(),
            "--to-many",
            template.to_str().unwrap(),
            "--by",
            "category",
            "--partition-strategy",
            "nosort-evict",
            "--max-open-partitions",
            "2",
            "--overwrite",
        ])
        .assert()
        .success();

    assert!(output_dir.join("a_0.parquet").exists());
    assert!(output_dir.join("b_0.parquet").exists());
    assert!(output_dir.join("c_0.parquet").exists());

    // a reappears after eviction, so a_1.parquet should exist
    assert!(
        output_dir.join("a_1.parquet").exists(),
        "the template should render the reopened partition's next file number"
    );
    assert!(output_dir.join("b_1.parquet").exists());
}

#[test]
fn preserving_the_input_order_keeps_the_order_of_a_vortex_file() {
    // The file has a chunk of 32,768 rows and a smaller one, which is ready first. This needs the
    // command, because a test has only one thread to read them.
    const ROWS: i32 = 50_000;
    let temp_dir = TempDir::new().unwrap();
    let arrow = temp_dir.path().join("input.arrow");
    let vortex = temp_dir.path().join("input.vortex");
    let output = temp_dir.path().join("output.arrow");
    let mut rng = SmallRng::seed_from_u64(1);
    let lists = (0..ROWS).map(|_| Some([rng.random::<f64>(), rng.random()].map(Some)));
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int32Array::from_iter_values(0..ROWS)) as ArrayRef,
        ),
        (
            "values",
            Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(lists)),
        ),
    ])
    .unwrap();
    TestFile::write_arrow_batch(&arrow, &batch);

    for (from, to) in [(&arrow, &vortex), (&vortex, &output)] {
        cargo::cargo_bin_cmd!("silk-chiffon")
            .args(["transform", "--preserve-input-order"])
            .args(["--from", from.to_str().unwrap()])
            .args(["--to", to.to_str().unwrap()])
            .assert()
            .success();
    }

    let ids = TestExtract::i32_all(&TestFile::read_arrow(&output), "id");
    assert!(ids.into_iter().eq(0..ROWS), "the rows are in another order");
}
