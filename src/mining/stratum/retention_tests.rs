use super::*;

#[test]
fn rapid_job_turnover_keeps_the_latest_jobs_until_expiry() {
    let now = Instant::now();
    let policy = Retention::default();
    let cap = policy.max_jobs as u64;
    let lifetime = policy.duration;
    let mut leases = Leases::new(policy);

    for id in 0..=cap {
        leases.insert(id, id, now + Duration::from_millis(id)).unwrap();
    }
    assert_eq!(leases.entries.len(), cap as usize);
    assert_eq!(leases.get(0), None);
    assert_eq!(leases.get(1), Some(&1));
    assert_eq!(leases.get(cap), Some(&cap));

    leases.expire(now + lifetime + Duration::from_millis(1));
    assert_eq!(leases.get(1), None);
    assert_eq!(leases.get(cap), Some(&cap));
    leases.expire(now + lifetime + Duration::from_millis(cap));
    assert!(leases.entries.is_empty());
}
