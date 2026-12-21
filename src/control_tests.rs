use super::*;
#[test]
fn control_frames_are_bounded_in_both_directions() {
    let mut input = std::io::Cursor::new(b"{}\nnext");
    assert_eq!(read_frame(&mut input).unwrap(), b"{}");
    let mut oversized = std::io::Cursor::new(vec![b' '; MAX_FRAME + 1]);
    assert!(matches!(
        read_frame(&mut oversized),
        Err(crate::Error::Invalid(_))
    ));

    let request = Request {
        token: "00".repeat(32),
        command: Command::WithdrawalReply {
            slatepack: "\n".repeat(crate::wallet::payments::MAX_SLATEPACK_BYTES),
        },
    };
    let encoded = serde_json::to_vec(&request).unwrap();
    assert!(encoded.len() <= MAX_FRAME);
}

#[test]
fn control_requests_are_authenticated_and_endpoint_is_removed_on_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let listener = Listener::bind(dir.path()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(endpoint_path(dir.path()))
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
            .block_on(serve_async(listener, signal, |request| {
                assert!(matches!(
                    request.command,
                    Command::Withdraw { amount: None, .. }
                ));
                Response {
                    result: ResponseResult::Ok {
                        value: ResponseValue::Withdrawal(WithdrawalResult::Idle),
                    },
                }
            }))
    });
    let response = call(
        dir.path(),
        Command::Withdraw {
            amount: None,
            amount_includes_fee: false,
            expected_fee: None,
        },
    )
    .unwrap();
    assert!(matches!(
        response.result,
        ResponseResult::Ok {
            value: ResponseValue::Withdrawal(WithdrawalResult::Idle)
        }
    ));
    let mut endpoint = read_endpoint(&endpoint_path(dir.path())).unwrap();
    let changed = if endpoint.token.starts_with('0') {
        "1"
    } else {
        "0"
    };
    endpoint.token.replace_range(..1, changed);
    crate::secure_file::publish_atomic(
        &endpoint_path(dir.path()),
        &serde_json::to_vec(&endpoint).unwrap(),
        true,
    )
    .unwrap();
    let response = call(dir.path(), Command::Status).unwrap();
    assert!(matches!(response.result, ResponseResult::Err { code, .. } if code == "auth"));
    stop.send(true).unwrap();
    server.join().unwrap().unwrap();
    assert!(!endpoint_path(dir.path()).exists());
}
