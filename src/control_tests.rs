use super::*;
#[test]
fn control_frames_are_bounded_in_both_directions() {
    let mut input = std::io::Cursor::new(b"{}\nnext");
    assert_eq!(read_frame(&mut input, None).unwrap(), b"{}");
    let mut oversized = std::io::Cursor::new(vec![b' '; MAX_FRAME + 1]);
    assert!(matches!(
        read_frame(&mut oversized, None),
        Err(crate::Error::Invalid(_))
    ));

    let request = Request {
        token: "00".repeat(32),
        command: Command::WithdrawalReply {
            slatepack: "\0".repeat(crate::wallet::payments::MAX_SLATEPACK_BYTES),
        },
    };
    let mut encoded = serde_json::to_vec(&request).unwrap();
    encoded.push(b'\n');
    let decoded: Request =
        serde_json::from_slice(&read_frame(&mut std::io::Cursor::new(encoded), None).unwrap())
            .unwrap();
    assert!(
        matches!(decoded.command, Command::WithdrawalReply { slatepack }
        if slatepack.len() == crate::wallet::payments::MAX_SLATEPACK_BYTES)
    );
}

#[test]
fn control_requests_are_authenticated_and_endpoint_is_removed_on_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let listener = Listener::bind(dir.path()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(socket_path(dir.path()))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600,
        );
    }
    let (stop, signal) = watch::channel(false);
    let server = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(serve_async(listener, signal, |_| Response {
                result: ResponseResult::Ok {
                    value: serde_json::json!({"running":true}),
                },
            }))
    });
    let response = call(dir.path(), Command::Status).unwrap();
    assert!(matches!(response.result, ResponseResult::Ok { value } if value["running"] == true));
    let mut endpoint = read_endpoint(&socket_path(dir.path())).unwrap();
    let changed = if endpoint.token.starts_with('0') {
        "1"
    } else {
        "0"
    };
    endpoint.token.replace_range(..1, changed);
    crate::secure_file::publish_atomic(
        &socket_path(dir.path()),
        &serde_json::to_vec(&endpoint).unwrap(),
        true,
    )
    .unwrap();
    let response = call(dir.path(), Command::Status).unwrap();
    assert!(matches!(response.result, ResponseResult::Err { code, .. } if code == "auth"));
    stop.send(true).unwrap();
    server.join().unwrap().unwrap();
    assert!(!socket_path(dir.path()).exists());
}
