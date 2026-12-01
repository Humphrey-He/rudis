use bytes::Bytes;
use rudis::storage::{SetCondition, ShardedDb, StorageError};
use std::time::Duration;

fn bytes(value: &'static [u8]) -> Bytes {
    Bytes::from_static(value)
}

#[test]
fn hash_storage_updates_fields_and_deletes_empty_hashes() {
    let db = ShardedDb::new(64).expect("valid shard count");
    let key = bytes(b"hash");
    assert_eq!(
        db.hset(
            key.clone(),
            vec![(bytes(b"one"), bytes(b"1")), (bytes(b"two"), bytes(b"2"))],
        )
        .unwrap(),
        2
    );
    assert_eq!(
        db.hset(key.clone(), vec![(bytes(b"one"), bytes(b"updated"))])
            .unwrap(),
        0
    );
    assert_eq!(
        db.hget(&key, &bytes(b"one")).unwrap(),
        Some(bytes(b"updated"))
    );

    let mut fields = db.hgetall(&key).unwrap();
    fields.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(
        fields,
        vec![
            (bytes(b"one"), bytes(b"updated")),
            (bytes(b"two"), bytes(b"2"))
        ]
    );
    assert_eq!(
        db.hdel(&key, &[bytes(b"one"), bytes(b"missing")]).unwrap(),
        1
    );
    assert_eq!(db.hdel(&key, &[bytes(b"two")]).unwrap(), 1);
    assert_eq!(db.hgetall(&key).unwrap(), Vec::new());
}

#[test]
fn list_storage_preserves_multi_push_order_and_handles_negative_ranges() {
    let db = ShardedDb::new(64).expect("valid shard count");
    let key = bytes(b"list");
    assert_eq!(
        db.lpush(key.clone(), vec![bytes(b"a"), bytes(b"b"), bytes(b"c")])
            .unwrap(),
        3
    );
    assert_eq!(
        db.rpush(key.clone(), vec![bytes(b"d"), bytes(b"e")])
            .unwrap(),
        5
    );
    assert_eq!(
        db.lrange(&key, 0, -1).unwrap(),
        vec![
            bytes(b"c"),
            bytes(b"b"),
            bytes(b"a"),
            bytes(b"d"),
            bytes(b"e")
        ]
    );
    assert_eq!(
        db.lrange(&key, -2, -1).unwrap(),
        vec![bytes(b"d"), bytes(b"e")]
    );
    assert_eq!(db.lrange(&key, 8, 12).unwrap(), Vec::<Bytes>::new());
    assert_eq!(db.lpop(&key).unwrap(), Some(bytes(b"c")));
    assert_eq!(db.rpop(&key).unwrap(), Some(bytes(b"e")));
}

#[test]
fn set_storage_deduplicates_members_and_supports_membership_changes() {
    let db = ShardedDb::new(64).expect("valid shard count");
    let key = bytes(b"set");
    assert_eq!(
        db.sadd(key.clone(), vec![bytes(b"a"), bytes(b"b"), bytes(b"a")])
            .unwrap(),
        2
    );
    assert!(db.sismember(&key, &bytes(b"a")).unwrap());
    assert!(!db.sismember(&key, &bytes(b"missing")).unwrap());
    let mut members = db.smembers(&key).unwrap();
    members.sort();
    assert_eq!(members, vec![bytes(b"a"), bytes(b"b")]);
    assert_eq!(db.srem(&key, &[bytes(b"a"), bytes(b"missing")]).unwrap(), 1);
    assert_eq!(db.smembers(&key).unwrap(), vec![bytes(b"b")]);
}

#[test]
fn storage_structures_return_wrongtype_for_other_value_kinds() {
    let db = ShardedDb::new(64).expect("valid shard count");
    let string_key = bytes(b"string");
    assert!(db
        .set_with_condition(
            string_key.clone(),
            bytes(b"value"),
            None,
            SetCondition::Always
        )
        .unwrap());

    assert!(matches!(
        db.hget(&string_key, &bytes(b"field")),
        Err(StorageError::WrongType)
    ));
    assert!(matches!(
        db.lrange(&string_key, 0, -1),
        Err(StorageError::WrongType)
    ));
    assert!(matches!(
        db.sismember(&string_key, &bytes(b"member")),
        Err(StorageError::WrongType)
    ));

    let hash_key = bytes(b"hash");
    db.hset(hash_key.clone(), vec![(bytes(b"field"), bytes(b"value"))])
        .unwrap();
    assert!(matches!(
        db.rpush(hash_key, vec![bytes(b"value")]),
        Err(StorageError::WrongType)
    ));

    let list_key = bytes(b"list");
    db.lpush(list_key.clone(), vec![bytes(b"value")]).unwrap();
    assert!(matches!(
        db.sadd(list_key, vec![bytes(b"member")]),
        Err(StorageError::WrongType)
    ));

    let set_key = bytes(b"set");
    db.sadd(set_key.clone(), vec![bytes(b"member")]).unwrap();
    assert!(matches!(
        db.hset(set_key, Vec::new()),
        Err(StorageError::WrongType)
    ));
}

#[test]
fn per_shard_memory_limit_evicts_the_least_recently_used_sampled_key() {
    let first_key = bytes(b"a");
    let second_key = bytes(b"b");
    let third_key = bytes(b"c");
    let sizing_db = ShardedDb::new(1).expect("valid shard count");
    sizing_db
        .set_with_condition(first_key.clone(), bytes(b"1"), None, SetCondition::Always)
        .unwrap();
    let memory_limit = sizing_db
        .memory_usage()
        .checked_mul(2)
        .expect("memory limit fits");
    let db = ShardedDb::with_maxmemory(1, Some(memory_limit)).expect("valid shard count");

    db.set_with_condition(first_key.clone(), bytes(b"1"), None, SetCondition::Always)
        .unwrap();
    db.set_with_condition(second_key.clone(), bytes(b"2"), None, SetCondition::Always)
        .unwrap();
    assert!(db.memory_usage() <= memory_limit);
    assert_eq!(db.get(&first_key).unwrap(), Some(bytes(b"1")));

    db.set_with_condition(third_key.clone(), bytes(b"3"), None, SetCondition::Always)
        .unwrap();
    assert_eq!(db.get(&first_key).unwrap(), Some(bytes(b"1")));
    assert_eq!(db.get(&second_key).unwrap(), None);
    assert_eq!(db.get(&third_key).unwrap(), Some(bytes(b"3")));
    assert!(db.memory_usage() <= memory_limit);
}

#[tokio::test]
async fn background_expiry_cleanup_reclaims_memory() {
    let db = std::sync::Arc::new(ShardedDb::new(64).expect("valid shard count"));
    assert!(db
        .set_with_condition(
            bytes(b"short-lived"),
            bytes(b"value"),
            Some(Duration::from_millis(20)),
            SetCondition::Always,
        )
        .unwrap());
    assert!(db.memory_usage() > 0);

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let cleanup_task = tokio::spawn(std::sync::Arc::clone(&db).run_expiry_cleanup(shutdown_rx));
    tokio::time::timeout(Duration::from_secs(1), async {
        while db.memory_usage() > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("background cleanup should reclaim the expired key");
    shutdown_tx.send(true).expect("signal cleanup shutdown");
    cleanup_task.await.expect("cleanup task should finish");
}
