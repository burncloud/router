use core::cmp::Ordering;
use std::collections::BTreeSet;

use kernel::model::{ChannelId, CustomerType, ModelId};
use router::model::{ChannelCandidate, ChannelMetrics, ModelAverages};
use router::ports::ChannelRanker;

/// 尚未积累指标或未知渠道时使用的空指标兜底值。
pub const EMPTY_METRICS: ChannelMetrics = ChannelMetrics {
    requests: 0,
    failures: 0,
    ttft_p50_millis: None,
    output_tokens_per_second: None,
};

/// 尚未积累模型级均值时使用的空均值兜底值。
pub const EMPTY_AVERAGES: ModelAverages = ModelAverages {
    ttft_p50_millis: None,
    output_tokens_per_second: None,
};

const MIN_STABLE_REQUESTS: u64 = 20;

/// 按 `next` 契约实现的纯计算渠道排序器，不读时钟，不访问存储。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DefaultChannelRanker;

impl ChannelRanker for DefaultChannelRanker {
    fn rank(
        &self,
        customer: CustomerType,
        _model: &ModelId,
        candidates: &[ChannelCandidate],
        averages: &ModelAverages,
    ) -> Vec<ChannelId> {
        let mut seen = BTreeSet::new();
        let unique: Vec<&ChannelCandidate> = candidates
            .iter()
            .filter(|candidate| seen.insert(candidate.channel.0.as_str()))
            .collect();
        if unique.is_empty() {
            return Vec::new();
        }
        let mut selected = match customer {
            CustomerType::Cheapest => unique,
            CustomerType::Stable => select_stable(&unique, averages),
            CustomerType::Quality => select_quality(&unique, averages),
        };
        match customer {
            CustomerType::Cheapest | CustomerType::Stable => {
                selected.sort_by(|left, right| cmp_price_then_id(left, right));
            }
            CustomerType::Quality => {
                selected.sort_by(|left, right| cmp_quality_then_id(left, right));
            }
        }
        selected
            .into_iter()
            .map(|candidate| candidate.channel.clone())
            .collect()
    }
}

fn is_stable(metrics: ChannelMetrics) -> bool {
    metrics.requests >= MIN_STABLE_REQUESTS
        && u128::from(metrics.failures) * 100 <= u128::from(metrics.requests)
}

fn speed_ok(metrics: ChannelMetrics, averages: &ModelAverages) -> bool {
    matches!(
        (
            metrics.output_tokens_per_second,
            averages.output_tokens_per_second
        ),
        (Some(speed), Some(avg)) if speed >= avg
    )
}

fn ttft_ok(metrics: ChannelMetrics, averages: &ModelAverages) -> bool {
    matches!(
        (metrics.ttft_p50_millis, averages.ttft_p50_millis),
        (Some(ttft), Some(avg)) if ttft <= avg
    )
}

fn select_stable<'a>(
    candidates: &[&'a ChannelCandidate],
    averages: &ModelAverages,
) -> Vec<&'a ChannelCandidate> {
    let tier1: Vec<&'a ChannelCandidate> = candidates
        .iter()
        .copied()
        .filter(|candidate| is_stable(candidate.metrics) && speed_ok(candidate.metrics, averages))
        .collect();
    if !tier1.is_empty() {
        return tier1;
    }
    let tier2: Vec<&'a ChannelCandidate> = candidates
        .iter()
        .copied()
        .filter(|candidate| is_stable(candidate.metrics))
        .collect();
    if !tier2.is_empty() {
        return tier2;
    }
    candidates.to_vec()
}

fn select_quality<'a>(
    candidates: &[&'a ChannelCandidate],
    averages: &ModelAverages,
) -> Vec<&'a ChannelCandidate> {
    let tier1: Vec<&'a ChannelCandidate> = candidates
        .iter()
        .copied()
        .filter(|candidate| {
            is_stable(candidate.metrics)
                && ttft_ok(candidate.metrics, averages)
                && speed_ok(candidate.metrics, averages)
        })
        .collect();
    if !tier1.is_empty() {
        return tier1;
    }
    let tier2: Vec<&'a ChannelCandidate> = candidates
        .iter()
        .copied()
        .filter(|candidate| is_stable(candidate.metrics))
        .collect();
    if !tier2.is_empty() {
        return tier2;
    }
    candidates.to_vec()
}

fn cmp_price_then_id(left: &ChannelCandidate, right: &ChannelCandidate) -> Ordering {
    left.price
        .minor_units
        .cmp(&right.price.minor_units)
        .then_with(|| left.channel.0.cmp(&right.channel.0))
}

fn cmp_quality_then_id(left: &ChannelCandidate, right: &ChannelCandidate) -> Ordering {
    let ttft = match (left.metrics.ttft_p50_millis, right.metrics.ttft_p50_millis) {
        (Some(a), Some(b)) => a.cmp(&b),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    };
    let speed = match (
        left.metrics.output_tokens_per_second,
        right.metrics.output_tokens_per_second,
    ) {
        (Some(a), Some(b)) => b.cmp(&a),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    };
    ttft.then(speed)
        .then_with(|| left.channel.0.cmp(&right.channel.0))
}

#[cfg(test)]
mod tests {
    use kernel::model::{ChannelId, Currency, CustomerType, ModelId, Money};
    use router::model::{ChannelCandidate, ChannelMetrics, ModelAverages};
    use router::ports::ChannelRanker;

    use super::{DefaultChannelRanker, EMPTY_AVERAGES, EMPTY_METRICS};

    fn cand(
        id: &str,
        price: u64,
        requests: u64,
        failures: u64,
        ttft: Option<u64>,
        speed: Option<u64>,
    ) -> ChannelCandidate {
        ChannelCandidate {
            channel: ChannelId(String::from(id)),
            price: Money {
                currency: Currency::Usd,
                minor_units: price,
            },
            metrics: ChannelMetrics {
                requests,
                failures,
                ttft_p50_millis: ttft,
                output_tokens_per_second: speed,
            },
        }
    }

    fn ids(list: Vec<ChannelId>) -> Vec<String> {
        list.into_iter().map(|ch| ch.0).collect()
    }

    #[test]
    fn cheapest_sorts_by_price_then_id_and_deduplicates() {
        let model = ModelId(String::from("gpt"));
        assert_eq!(
            DefaultChannelRanker.rank(CustomerType::Cheapest, &model, &[], &EMPTY_AVERAGES),
            []
        );
        let list = vec![
            cand("ch-b", 100, 100, 50, None, None),
            cand("ch-a", 100, 0, 0, None, None),
            cand("ch-c", 50, 0, 0, None, None),
            cand("ch-a", 1, 100, 0, Some(1), Some(999)),
        ];
        assert_eq!(
            ids(DefaultChannelRanker.rank(CustomerType::Cheapest, &model, &list, &EMPTY_AVERAGES)),
            ["ch-c", "ch-a", "ch-b"]
        );
    }

    #[test]
    fn stable_applies_tiers_and_boundaries() {
        let model = ModelId(String::from("gpt"));
        let avg = ModelAverages {
            ttft_p50_millis: Some(300),
            output_tokens_per_second: Some(50),
        };
        let list = vec![
            cand("ch-low-req", 10, 19, 0, Some(100), Some(100)),
            cand("ch-high-fail", 15, 100, 2, Some(100), Some(100)),
            cand("ch-slow", 20, 100, 1, Some(100), Some(49)),
            cand("ch-ok-b", 40, 20, 0, None, Some(50)),
            cand("ch-ok-a", 40, u64::MAX, u64::MAX / 100, None, Some(80)),
            cand("ch-ok-cheap", 30, 100, 1, None, Some(50)),
        ];
        assert_eq!(
            ids(DefaultChannelRanker.rank(CustomerType::Stable, &model, &list, &avg)),
            ["ch-ok-cheap", "ch-ok-a", "ch-ok-b"]
        );

        let high_avg = ModelAverages {
            ttft_p50_millis: Some(100),
            output_tokens_per_second: Some(500),
        };
        assert_eq!(
            ids(DefaultChannelRanker.rank(CustomerType::Stable, &model, &list, &high_avg)),
            ["ch-slow", "ch-ok-cheap", "ch-ok-a", "ch-ok-b"]
        );

        let empty_list = vec![
            ChannelCandidate {
                channel: ChannelId(String::from("ch-2")),
                price: Money {
                    currency: Currency::Usd,
                    minor_units: 20,
                },
                metrics: EMPTY_METRICS,
            },
            ChannelCandidate {
                channel: ChannelId(String::from("ch-1")),
                price: Money {
                    currency: Currency::Usd,
                    minor_units: 10,
                },
                metrics: EMPTY_METRICS,
            },
        ];
        assert_eq!(
            ids(DefaultChannelRanker.rank(
                CustomerType::Stable,
                &model,
                &empty_list,
                &EMPTY_AVERAGES,
            )),
            ["ch-1", "ch-2"]
        );
    }

    #[test]
    fn quality_applies_tiers_none_ordering_and_ignores_price() {
        let model = ModelId(String::from("gpt"));
        let avg = ModelAverages {
            ttft_p50_millis: Some(300),
            output_tokens_per_second: Some(50),
        };
        let list = vec![
            cand("ch-slow-ttft", 1, 100, 0, Some(301), Some(90)),
            cand("ch-slow-spd", 1, 100, 0, Some(100), Some(49)),
            cand("ch-q-b", 999, 100, 0, Some(200), Some(60)),
            cand("ch-q-a", 500, 100, 0, Some(200), Some(60)),
            cand("ch-q-fast", 800, 100, 0, Some(200), Some(80)),
            cand("ch-q-best", 1000, 100, 0, Some(150), Some(50)),
        ];
        assert_eq!(
            ids(DefaultChannelRanker.rank(CustomerType::Quality, &model, &list, &avg)),
            ["ch-q-best", "ch-q-fast", "ch-q-a", "ch-q-b"]
        );

        let fallback_tier2 = vec![
            cand("ch-unstable", 1, 5, 0, Some(10), Some(999)),
            cand("ch-none-both", 1, 100, 0, None, None),
            cand("ch-none-spd", 1, 100, 0, Some(200), None),
            cand("ch-some-both", 1, 100, 0, Some(200), Some(40)),
        ];
        assert_eq!(
            ids(DefaultChannelRanker.rank(
                CustomerType::Quality,
                &model,
                &fallback_tier2,
                &EMPTY_AVERAGES,
            )),
            ["ch-some-both", "ch-none-spd", "ch-none-both"]
        );

        let fallback_tier3 = vec![
            cand("ch-z", 1, 0, 0, None, None),
            cand("ch-y", 1, 0, 0, None, Some(100)),
            cand("ch-x", 1, 0, 0, Some(100), None),
        ];
        assert_eq!(
            ids(DefaultChannelRanker.rank(
                CustomerType::Quality,
                &model,
                &fallback_tier3,
                &EMPTY_AVERAGES,
            )),
            ["ch-x", "ch-y", "ch-z"]
        );
    }
}
