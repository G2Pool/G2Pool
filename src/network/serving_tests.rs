use super::*;

struct LocalFailure {
    transient: bool,
}
fn healthy_core() -> Object {
    let core = crate::codec::Core {
        header: crate::codec::Blob(vec![1]),
        job: crate::codec::Blob(vec![2]),
        signature: [0; 64],
        bind_nonce: 0,
        binding_path: crate::codec::List(vec![]),
    };
    Object::new(
        Key::new(Kind::Core, core.work_id()),
        crate::codec::encode(&core).unwrap(),
    )
    .unwrap()
}
impl Source for LocalFailure {
    fn read(&self, key: Key) -> Result<Arc<[u8]>> {
        let healthy = healthy_core();
        if key == healthy.key {
            return Ok(healthy.bytes);
        }
        match key.id[0] {
            2 if self.transient => Err(Error::NativeUnavailable("native history pruned".into())),
            2 => Err(Error::Invalid("stored body corrupted")),
            3 => Err(Error::View),
            _ => Err(Error::Unavailable(key)),
        }
    }
}
#[test]
fn transient_native_serving_defers_only_affected_keys() {
    let keys = [healthy_core().key]
        .into_iter()
        .chain((2..=4).map(|n| Key::new(Kind::Core, [n; 32])))
        .collect::<Vec<_>>();
    let source = LocalFailure { transient: true };
    let reply = serve_objects_from(keys.clone(), |key| source.read(key)).unwrap();
    let Message::Reply {
        objects,
        missing,
        deferred,
    } = reply
    else {
        panic!("expected partial reply")
    };
    assert_eq!(
        objects.iter().map(|o| o.key).collect::<Vec<_>>(),
        vec![keys[0]]
    );
    assert_eq!(deferred, vec![keys[1], keys[2]]);
    assert_eq!(missing, vec![keys[3]]);
}
#[test]
fn corrupt_serving_material_is_not_disguised_as_missing() {
    let source = LocalFailure { transient: false };
    assert!(matches!(
        serve_objects_from(vec![Key::new(Kind::Core, [2; 32])], |key| source.read(key)),
        Err(Error::Invalid("stored body corrupted"))
    ));
}

#[test]
fn keyed_reply_reserves_only_the_payloads_it_can_serve() {
    use crate::codec::{Blob, TxOnly};
    let (mut node, _, _, _dir) = crate::node::tests::setup();
    let transaction = |byte, len| {
        Object::content(&TxOnly {
            native: Blob(vec![byte; len]),
        })
        .unwrap()
    };
    let [first, deferred, small] = [
        transaction(1, 4096),
        transaction(2, 4096),
        transaction(3, 64),
    ];
    let missing = Key::new(Kind::Transaction, [4; 32]);
    let keys = vec![first.key, deferred.key, small.key, missing];
    let base = wire::keyed_reply_base(keys.len());
    let size = base + 2 * wire::OBJECT_LENGTH_BYTES + first.bytes.len() + small.bytes.len();
    let expected = [first.key, small.key];
    let skipped = deferred.key;
    node.store.stage(&[first, deferred, small]).unwrap();
    let snapshot = node.store.read_source().unwrap().open().unwrap();
    let reply = serve_keyed(&snapshot, keys.clone(), size).unwrap();
    reply.validate_reply(&Message::Get(keys)).unwrap();
    assert_eq!(reply.encode().unwrap().len(), size);
    assert!(matches!(
        reply,
        Message::Reply { objects, deferred, missing: absent }
            if objects.iter().map(|object| object.key).eq(expected)
                && deferred == [skipped] && absent == [missing]
    ));
}
