use super::*;

#[test]
fn keyed_reply_reserves_only_the_payloads_it_can_serve() {
    use crate::{
        codec::{Blob, TxOnly},
        storage::{StorageLimits, Store},
    };
    let dir = tempfile::tempdir().unwrap();
    let mut store =
        Store::open(&dir.path().join("pool"), [1; 32], StorageLimits::default()).unwrap();
    let transaction = |byte, len| {
        Object::content(&TxOnly {
            native: Blob(vec![byte; len]),
        })
        .unwrap()
    };
    let [first, deferred, small] = [
        transaction(1, 240 * 1024),
        transaction(2, 300 * 1024),
        transaction(3, 64),
    ];
    let missing = Key::new(Kind::Transaction, [4; 32]);
    let keys = vec![first.key, deferred.key, small.key, missing];
    let base = wire::keyed_reply_base(keys.len());
    let size = base + 2 * wire::OBJECT_LENGTH_BYTES + first.bytes.len() + small.bytes.len();
    let expected = [first.key, small.key];
    let skipped = deferred.key;
    let large_first_size =
        wire::keyed_reply_base(3) + wire::OBJECT_LENGTH_BYTES + deferred.bytes.len();
    store.stage_checked(&[first, deferred, small]).unwrap();
    let snapshot = store.snapshot().unwrap();
    let reply = serve_keyed(&snapshot, keys.clone()).unwrap();
    reply.validate_reply(&Message::Get(keys)).unwrap();
    assert_eq!(reply.encode().unwrap().len(), size);
    assert!(matches!(
        reply,
        Message::Reply { objects, deferred, missing: absent }
            if objects.iter().map(|object| object.key).eq(expected)
                && deferred == [skipped] && absent == [missing]
    ));

    let keys = vec![skipped, expected[1], missing];
    let reply = serve_keyed(&snapshot, keys.clone()).unwrap();
    reply.validate_reply(&Message::Get(keys)).unwrap();
    assert_eq!(reply.encode().unwrap().len(), large_first_size);
    assert!(large_first_size > download::BULK_BATCH_BYTES);
    assert!(matches!(
        reply,
        Message::Reply { objects, deferred, missing: absent }
            if objects.iter().map(|object| object.key).eq([skipped])
                && deferred == [expected[1]] && absent == [missing]
    ));
}
