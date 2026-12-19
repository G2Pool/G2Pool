use super::*;

#[test]
fn log_filter_parses_directives_levels_and_target_prefixes() {
    let filter = LogFilter::parse("");
    assert_eq!(filter.level("g2pool"), LevelFilter::Info);
    assert_eq!(filter.level("g2pool::mining"), LevelFilter::Info);
    assert_eq!(filter.level("g2pool_extra"), LevelFilter::Warn);
    assert_eq!(filter.level("grin_chain"), LevelFilter::Warn);
    assert_eq!(filter.max_level(), LevelFilter::Info);

    let filter = LogFilter::parse("debug");
    assert_eq!(filter.level("g2pool"), LevelFilter::Debug);
    assert_eq!(filter.level("grin_chain"), LevelFilter::Debug);
    assert_eq!(filter.max_level(), LevelFilter::Debug);
    assert_eq!(LogFilter::parse("off").max_level(), LevelFilter::Off);

    let filter = LogFilter::parse("g2pool=info,g2pool::network=debug");
    assert_eq!(filter.level("g2pool::network"), LevelFilter::Debug);
    assert_eq!(filter.level("g2pool::network::transport"), LevelFilter::Debug);
    assert_eq!(filter.level("g2pool::network_extra"), LevelFilter::Info);
    assert_eq!(filter.level("grin_chain"), LevelFilter::Warn);
    assert_eq!(filter.max_level(), LevelFilter::Debug);
    let narrow = LogFilter::parse("g2pool::network=debug");
    assert_eq!(narrow.level("g2pool::mining"), LevelFilter::Info);
    assert_eq!(narrow.level("g2pool::network"), LevelFilter::Debug);

    let filter = LogFilter::parse(
        " , nonsense, =trace, g2pool=, grin_chain=oops, grin_chain=info, bad target=trace",
    );
    assert_eq!(filter.level("g2pool"), LevelFilter::Info);
    assert_eq!(filter.level("grin_chain"), LevelFilter::Info);
    assert_eq!(filter.level("bad target"), LevelFilter::Warn);
    assert_eq!(filter.max_level(), LevelFilter::Info);
}
