use std::{collections::BTreeMap, path::Path};

use bytes::Bytes;
use proptest::prelude::*;
use proptest::{
    prop_oneof,
    strategy::{Just, Strategy},
};
use temp_dir::TempDir;

use crate::types::Value;
use crate::{
    LeveledCompactionOptions,
    core::{CoreOptions, CoreStorageInner},
    memtable::Memtable,
};

const KEYSPACE: usize = 48;
const MAX_COMPACTION_ROUNDS: usize = 16;

#[derive(Clone, Debug)]
enum Op {
    Put(usize, usize),
    Delete(usize),
    DeleteAll,
    Get(usize),
    Scan(usize, usize),
    Flush,
    Compact,
    Reopen,
}

fn key(i: usize) -> Bytes {
    Bytes::from(format!("key_{i:03}"))
}

fn value(step: usize, len: usize) -> Bytes {
    let mut value = format!("v{step}:").into_bytes();
    value.resize(len.max(value.len()), b'.');
    Bytes::from(value)
}

fn op_strategy() -> impl Strategy<Value = Op> {
    let key = 0..KEYSPACE;
    let len = prop_oneof![
        88 => 1usize..=32,
        10 => 4_000usize..=6_000,
        2 => 70_000usize..=72_000,
    ];

    prop_oneof![
        40 => (key.clone(), len).prop_map(|(k, len)| Op::Put(k, len)),
        15 => key.clone().prop_map(Op::Delete),
        2 => Just(Op::DeleteAll),
        15 => key.clone().prop_map(Op::Get),
        10 => (key.clone(), key).prop_map(|(a, b)| Op::Scan(a.min(b), b.max(a))),
        8 => Just(Op::Flush),
        8 => Just(Op::Compact),
        4 => Just(Op::Reopen),
    ]
}

// A small enough memtable so that data spreads across memtables and SSTs
fn open(path: &Path) -> CoreStorageInner<Memtable> {
    CoreStorageInner::open(Some(CoreOptions {
        data_dir: path.to_path_buf(),
        max_memtable_size: 512,
        memtable_limit: 3,
        compaction_opts: crate::CompactionOptions::Leveled(LeveledCompactionOptions {
            max_output_size_mb: 64,
            level_size_multiplier: 2,
            max_levels: 3,
            l0_num_files_threshold: 2,
            base_level_size_mb: 1,
        }),
    }))
}

struct Harness {
    dir: TempDir,
    db: Option<CoreStorageInner<Memtable>>,
    model: BTreeMap<Bytes, Bytes>,
}

impl Harness {
    fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let db = Some(open(dir.path()));
        Self {
            dir,
            db,
            model: BTreeMap::new(),
        }
    }

    fn db(&self) -> &CoreStorageInner<Memtable> {
        self.db.as_ref().unwrap()
    }

    fn run(&mut self, step: usize, op: &Op) -> Result<(), TestCaseError> {
        match *op {
            Op::Put(k, len) => {
                let value = value(step, len);
                let result = self.db().put(key(k), value.clone());
                prop_assert!(result.is_ok(), "step {step}: {op:?} failed: {result:?}");
                self.model.insert(key(k), value.clone());
            }
            Op::Delete(k) => {
                let result = self.db().delete(key(k));
                prop_assert!(result.is_ok(), "step {step}: {op:?} failed: {result:?}");
                self.model.remove(&key(k));
            }
            Op::DeleteAll => {
                for k in std::mem::take(&mut self.model).into_keys() {
                    let result = self.db().delete(k);
                    prop_assert!(result.is_ok(), "step {step}: {op:?} failed: {result:?}");
                }
            }
            Op::Get(k) => self.check_get(k, &format!("step {step}: {op:?}"))?,
            Op::Scan(a, b) => self.check_scan(a, b, &format!("step {step}: {op:?}"))?,
            // Flush is a no-op on a BTreeMap, so just flush the memtable
            Op::Flush => {
                let result = self.db().force_flush_all();
                prop_assert!(result.is_ok(), "step {step}: {op:?} failed: {result:?}");
            }
            Op::Compact => {
                for _ in 0..MAX_COMPACTION_ROUNDS {
                    let db = self.db();
                    if db.generate_compaction_task(&db.state.load()).is_none() {
                        break;
                    }

                    let result = db.trigger_compact();
                    prop_assert!(result.is_ok(), "step {step}: {op:?} failed: {result:?}");
                }
            }
            Op::Reopen => {
                self.db = None;
                self.db = Some(open(self.dir.path()));
            }
        }

        Ok(())
    }

    fn check_get(&self, k: usize, context: &str) -> Result<(), TestCaseError> {
        let actual = self.db().get(key(k)).ok();
        let expected = self.model.get(&key(k)).cloned();
        prop_assert_eq!(actual, expected, "{}: get({:?})", context, key(k));
        Ok(())
    }

    fn check_scan(&self, a: usize, b: usize, context: &str) -> Result<(), TestCaseError> {
        let iter = self.db().scan(key(a), key(b));
        prop_assert!(iter.is_ok(), "{context}: scan failed");

        let mut actual = Vec::new();
        for (k, v) in iter.unwrap() {
            match v {
                Value::Plain(v) => actual.push((k, v)),
                Value::Tombstone => prop_assert!(false, "{context}: scan produced a tombstone"),
            }
        }
        let expected: Vec<(Bytes, Bytes)> = self
            .model
            .range(key(a)..=key(b))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        prop_assert_eq!(
            actual,
            expected,
            "{}: scan({:?}, {:?})",
            context,
            key(a),
            key(b)
        );
        Ok(())
    }

    fn check_all(&self, context: &str) -> Result<(), TestCaseError> {
        for k in 0..KEYSPACE {
            self.check_get(k, context)?
        }
        self.check_scan(0, KEYSPACE - 1, context)
    }
}

fn config() -> ProptestConfig {
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|cases| cases.parse().ok())
        .unwrap_or(64);

    ProptestConfig {
        cases,
        ..ProptestConfig::default()
    }
}

proptest! {
    #![proptest_config(config())]

    #[test]
    #[ignore]
    fn engine_matches_model(ops in prop::collection::vec(op_strategy(), 1..150)) {
        let mut harness = Harness::new();
        for (step, op) in ops.iter().enumerate() {
            harness.run(step, op)?;
        }
        harness.check_all("end")?;
    }
}
