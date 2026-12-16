//! 账户客户类型的查询和设置。
use crate::{AccountWire, ErrorCode, Route};
use kernel::model::CustomerType;
use serde::{Deserialize, Serialize};

/// 覆盖账户级渠道偏好。
pub const SET_CUSTOMER_TYPE: Route = Route {
    method: "POST",
    path: "/admin/v1/accounts/customer-type",
};
/// 查询账户当前的渠道偏好。
pub const LOOKUP_CUSTOMER_TYPE: Route = Route {
    method: "POST",
    path: "/admin/v1/accounts/customer-type/lookup",
};

/// 账户下所有密钥共用的渠道选择偏好。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CustomerTypeWire {
    /// 便宜优先。
    Cheapest,
    /// 稳定优先。
    Stable,
    /// 质量优先。
    Quality,
}

impl TryFrom<CustomerType> for CustomerTypeWire {
    type Error = ErrorCode;
    fn try_from(customer: CustomerType) -> Result<Self, Self::Error> {
        Ok(match customer {
            CustomerType::Cheapest => Self::Cheapest,
            CustomerType::Stable => Self::Stable,
            CustomerType::Quality => Self::Quality,
            _ => return Err(ErrorCode::Storage),
        })
    }
}

impl From<CustomerTypeWire> for CustomerType {
    fn from(customer: CustomerTypeWire) -> Self {
        match customer {
            CustomerTypeWire::Cheapest => Self::Cheapest,
            CustomerTypeWire::Stable => Self::Stable,
            CustomerTypeWire::Quality => Self::Quality,
        }
    }
}

/// 查询客户类型的请求。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CustomerLookup {
    /// 待查询的账户。
    pub account: AccountWire,
}

/// 设置请求和两个操作的成功响应。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CustomerSetting {
    /// 目标账户。
    pub account: AccountWire,
    /// 账户当前或待设置的偏好。
    pub customer_type: CustomerTypeWire,
}
