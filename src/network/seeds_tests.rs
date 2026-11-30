use super::*;

#[tokio::test(start_paused = true)]
async fn hostname_refresh_replaces_answers_and_failures_keep_them_until_grace() {
    let names = [
        ("seed.example.org".into(), 13417),
        ("other.example.org".into(), 13417),
    ];
    let fixed = ["127.0.0.1:3417".parse().unwrap()];
    let mut answers = [None, None];
    let start = Instant::now();
    let addr = |last| format!("127.0.0.{last}:13417").parse().unwrap();
    let ipv6 = "[::1]:13417".parse().unwrap();
    resolve_with(&names, &mut answers, start, move |host, _| async move {
        Ok(vec![addr(if host == "seed.example.org" { 2 } else { 4 })])
    })
    .await;
    assert_eq!(
        selected_addresses(&mut answers, &fixed, start),
        BTreeSet::from([fixed[0], addr(2), addr(4)])
    );

    let refresh = move |host: String, _| async move {
        Ok(vec![if host == "seed.example.org" {
            addr(3)
        } else {
            ipv6
        }])
    };
    let now = start + REFRESH_INTERVAL;
    resolve_with(&names, &mut answers, now, refresh).await;
    assert_eq!(
        selected_addresses(&mut answers, &fixed, now),
        BTreeSet::from([fixed[0], addr(3), ipv6])
    );

    let now = start + ANSWER_GRACE;
    resolve_with(&names, &mut answers, now, |_, _| std::future::pending()).await;
    assert_eq!(
        selected_addresses(&mut answers, &fixed, now),
        BTreeSet::from([fixed[0], addr(3), ipv6])
    );
    let now = now + REFRESH_INTERVAL;
    resolve_with(&names, &mut answers, now, |_, _| async {
        Err(io::ErrorKind::NotFound.into())
    })
    .await;
    assert_eq!(
        selected_addresses(&mut answers, &fixed, now),
        BTreeSet::from(fixed)
    );
}

#[tokio::test]
async fn dns_answers_are_deduplicated_and_capped_with_fixed_seeds() {
    let names = [
        ("first.example.org".into(), 3417),
        ("second.example.org".into(), 3417),
    ];
    let fixed: Vec<SocketAddr> = (1..=peers::MAX_SEEDS - 4)
        .map(|last| format!("127.0.1.{last}:3417").parse().unwrap())
        .collect();
    let mut answers = [None, None];
    let now = Instant::now();
    resolve_with(&names, &mut answers, now, |host, port| async move {
        let subnet = if host == "first.example.org" { 2 } else { 3 };
        Ok([
            format!("0.0.0.0:{port}"),
            format!("127.0.{subnet}.1:{port}"),
            format!("127.0.{subnet}.1:{port}"),
            format!("127.0.{subnet}.2:{port}"),
            format!("[2001:db8:{subnet}::1]:{port}"),
            format!("[2001:db8:{subnet}::2]:{port}"),
        ]
        .map(|address| address.parse().unwrap())
        .to_vec())
    })
    .await;
    let expected = fixed.iter().copied().chain(
        [
            "127.0.2.1:3417",
            "127.0.2.2:3417",
            "[2001:db8:2::1]:3417",
            "[2001:db8:2::2]:3417",
        ]
        .map(|address| address.parse().unwrap()),
    );
    let selected = selected_addresses(&mut answers, &fixed, now);
    assert_eq!(selected.len(), peers::MAX_SEEDS);
    assert_eq!(selected, expected.collect());
}
