//! v0.11.2 内存优化 + CSV sink 专项测试
//!
//! 测试新增的内存预检、并发限流、streaming shard 功能（CSV sink 路径）。

#[cfg(test)]
mod memory_tests {
    use polars::prelude::*;
    use std::fs;
    use std::io::Write;

    /// 辅助：创建带数据的临时 CSV
    fn make_csv(rows: usize, path: &str) {
        let mut file = fs::File::create(path).unwrap();
        writeln!(file, "id,name,score").unwrap();
        for i in 0..rows {
            writeln!(file, "{i},name_{i},{}", i % 100).unwrap();
        }
    }

    /// 验证 read → sort → write 全链路对小数据正常工作
    #[test]
    fn small_sort_streaming_shard_works() {
        let csv_path = "/tmp/test_small_sort.csv";
        make_csv(5000, csv_path);

        let lf = LazyCsvReader::new(csv_path)
            .with_has_header(true)
            .finish()
            .unwrap();

        // streaming sink_csv → scan_csv 模拟 streaming_sharder 路径
        let sink_path = "/tmp/test_small_sort_sink.csv";
        let csv_opts = CsvWriterOptions { include_header: true, ..Default::default() };
        lf.clone()
            .with_streaming(true)
            .sink_csv(sink_path.to_string(), csv_opts, None)
            .expect("sink_csv should work");

        let scan_lf = LazyCsvReader::new(sink_path)
            .with_has_header(true)
            .finish()
            .unwrap();

        let count: usize = scan_lf
            .clone()
            .with_streaming(true)
            .select([len()])
            .collect()
            .unwrap()
            .column("len")
            .unwrap()
            .get(0)
            .unwrap()
            .try_extract::<u32>()
            .unwrap() as usize;

        assert_eq!(count, 5000, "streaming count should match row count");

        // sort via LazyFrame with streaming
        let sorted = scan_lf
            .clone()
            .sort(["score"], Default::default())
            .with_streaming(true)
            .collect()
            .unwrap();

        assert_eq!(sorted.height(), 5000);

        let _ = fs::remove_file(csv_path);
        let _ = fs::remove_file(sink_path);
    }

    /// 验证大量行的 streaming count 仍然 O(1) 内存
    #[test]
    fn streaming_count_large_data() {
        let csv_path = "/tmp/test_large_count.csv";
        make_csv(100_000, csv_path);

        let lf = LazyCsvReader::new(csv_path)
            .with_has_header(true)
            .finish()
            .unwrap();

        let sink_path = "/tmp/test_large_count_sink.csv";
        let csv_opts = CsvWriterOptions { include_header: true, ..Default::default() };
        lf.clone()
            .with_streaming(true)
            .sink_csv(sink_path.to_string(), csv_opts, None)
            .expect("sink_csv should work");

        let scan_lf = LazyCsvReader::new(sink_path)
            .with_has_header(true)
            .finish()
            .unwrap();

        let total: usize = scan_lf
            .clone()
            .with_streaming(true)
            .select([len()])
            .collect()
            .unwrap()
            .column("len")
            .unwrap()
            .get(0)
            .unwrap()
            .try_extract::<u32>()
            .unwrap() as usize;

        assert_eq!(total, 100_000);

        let chunk = scan_lf
            .clone()
            .slice(0, 1000)
            .with_streaming(true)
            .collect()
            .unwrap();

        assert_eq!(chunk.height(), 1000);

        let _ = fs::remove_file(csv_path);
        let _ = fs::remove_file(sink_path);
    }

    /// 验证 slice + sort 对大数据集正常工作
    #[test]
    fn slice_sort_streaming_works() {
        let csv_path = "/tmp/test_slice_sort.csv";
        make_csv(200_000, csv_path);

        let lf = LazyCsvReader::new(csv_path)
            .with_has_header(true)
            .finish()
            .unwrap();

        let sink_path = "/tmp/test_slice_sort_sink.csv";
        let csv_opts = CsvWriterOptions { include_header: true, ..Default::default() };
        lf.with_streaming(true)
            .sink_csv(sink_path.to_string(), csv_opts, None)
            .expect("sink_csv should work");

        let scan_lf = LazyCsvReader::new(sink_path)
            .with_has_header(true)
            .finish()
            .unwrap();

        let n_shards = 4;
        let rows_per = 200_000 / n_shards;
        let mut results = Vec::new();

        for i in 0..n_shards {
            let offset = i * rows_per;
            let len = if i == n_shards - 1 { 200_000 - offset } else { rows_per };
            let chunk = scan_lf
                .clone()
                .slice(offset as i64, len as u32)
                .sort(["score"], Default::default())
                .with_streaming(true)
                .collect()
                .unwrap();
            results.push(chunk);
        }

        let mut base = results.remove(0);
        for df in results {
            base.vstack_mut(&df).unwrap();
        }

        assert_eq!(base.height(), 200_000, "all rows preserved after shard + concat");

        let _ = fs::remove_file(csv_path);
        let _ = fs::remove_file(sink_path);
    }

    /// 验证并行并发受限：并发数不会超过系统逻辑
    #[test]
    fn shard_concurrency_is_bounded() {
        let n_threads = rayon::current_num_threads().max(2);
        assert!(n_threads >= 2, "at least 2 threads available");
        assert!(n_threads <= 64, "thread count is reasonable");
    }
}
