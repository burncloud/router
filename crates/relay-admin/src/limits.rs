//! 设置密钥限额使用的管理请求与回执。
use crate::{AccountWire, KeyIdWire, MoneyWire, Route};
use identity::model::{KeyLimit, LimitPeriod, RequestsPerMinute, SpendLimit};
use serde::{Deserialize, Deserializer, Serialize};

/// 覆盖单把密钥的完整策略，两个限额字段均须明确给出。
pub const SET_KEY_LIMITS: Route = Route {
    method: "POST",
    path: "/admin/v1/keys/limits",
};

/// 消费限额的统计周期。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeriodWire {
    /// UTC 自然日。
    Daily,
    /// UTC 自然月。
    Monthly,
    /// 该密钥的整个生命周期。
    Lifetime,
}

/// 单个周期的金额上限。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpendWire {
    /// 结算统计周期。
    pub period: PeriodWire,
    /// 含在途冻结的准入上限，以纳美元表示。
    pub amount: MoneyWire,
}

fn required<'de, T: Deserialize<'de>, D: Deserializer<'de>>(de: D) -> Result<Option<T>, D::Error> {
    Option::deserialize(de)
}

/// 完整替换的密钥策略，成功时返回相同字段。传入 null 撤销该项限制，传入零保留零上限。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyLimitsWire {
    /// 拥有当前密钥的账户。
    pub account: AccountWire,
    /// 签发时返回的密钥标识。
    pub key_id: KeyIdWire,
    /// 过去 60 秒放行请求数的上限。
    #[serde(deserialize_with = "required")]
    pub requests_per_minute: Option<u32>,
    /// 可选的单周期消费上限。
    #[serde(deserialize_with = "required")]
    pub spend: Option<SpendWire>,
}

impl From<&KeyLimitsWire> for KeyLimit {
    fn from(wire: &KeyLimitsWire) -> Self {
        Self::new(
            wire.spend.map(|s| {
                SpendLimit::new(
                    s.amount.into(),
                    match s.period {
                        PeriodWire::Daily => LimitPeriod::Daily,
                        PeriodWire::Monthly => LimitPeriod::Monthly,
                        PeriodWire::Lifetime => LimitPeriod::Lifetime,
                    },
                )
            }),
            wire.requests_per_minute.map(RequestsPerMinute::new),
        )
    }
}
