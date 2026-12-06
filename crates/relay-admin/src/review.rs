pub mod model {
    use billing::model::{Direction, Entry, EntryRef, LedgerAccount};
    use kernel::model::{KeyId, RequestId, UnixMillis};
    use serde::{Deserialize, Serialize};

    use crate::{AccountWire, CreditIdWire, ErrorCode, KeyIdWire, MoneyWire};

    /// 账本方向，对齐 `Direction`。
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum LedgerDirection {
        Debit,
        Credit,
    }
    /// 分录引用。只有现有的请求或入账单号，不含发票号。
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum EntryRefWire {
        Request(String),
        Credit(String),
    }
    /// 账本科目，对齐 `LedgerAccount`。不含渠道或价格版本。
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum LedgerAccountWire {
        Available(AccountWire),
        Held(AccountWire),
        Revenue,
        Funding,
    }
    /// 一条账本行，字段对齐现有 `Entry`。不含渠道、官网价、折扣、售价版本或税务字段。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct LedgerLine {
        pub reference: EntryRefWire,
        pub account: LedgerAccountWire,
        pub key_id: Option<KeyIdWire>,
        pub direction: LedgerDirection,
        pub amount: MoneyWire,
        pub at: u64,
    }
    impl From<Entry> for LedgerLine {
        fn from(value: Entry) -> Self {
            Self {
                reference: match value.reference {
                    EntryRef::Request(id) => EntryRefWire::Request(id.0),
                    EntryRef::Credit(id) => EntryRefWire::Credit(id.0),
                },
                account: match value.account {
                    LedgerAccount::Available(account) => {
                        LedgerAccountWire::Available(account.into())
                    }
                    LedgerAccount::Held(account) => LedgerAccountWire::Held(account.into()),
                    LedgerAccount::Revenue => LedgerAccountWire::Revenue,
                    LedgerAccount::Funding => LedgerAccountWire::Funding,
                },
                key_id: value.key.map(KeyIdWire::from),
                direction: match value.direction {
                    Direction::Debit => LedgerDirection::Debit,
                    Direction::Credit => LedgerDirection::Credit,
                },
                amount: value.amount.into(),
                at: value.at.0,
            }
        }
    }
    impl TryFrom<LedgerLine> for Entry {
        type Error = ErrorCode;

        fn try_from(value: LedgerLine) -> Result<Self, Self::Error> {
            let reference = match value.reference {
                EntryRefWire::Request(id) => EntryRef::Request(RequestId(id)),
                EntryRefWire::Credit(id) => EntryRef::Credit(CreditIdWire(id).to_credit()?),
            };
            Ok(Self {
                reference,
                account: match value.account {
                    LedgerAccountWire::Available(account) => {
                        LedgerAccount::Available(account.into())
                    }
                    LedgerAccountWire::Held(account) => LedgerAccount::Held(account.into()),
                    LedgerAccountWire::Revenue => LedgerAccount::Revenue,
                    LedgerAccountWire::Funding => LedgerAccount::Funding,
                },
                key: value.key_id.map(KeyId::from),
                direction: match value.direction {
                    LedgerDirection::Debit => Direction::Debit,
                    LedgerDirection::Credit => Direction::Credit,
                },
                amount: value.amount.into(),
                at: UnixMillis(value.at),
                basis: None,
            })
        }
    }
    /// 按账户和时间范围查账单。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct LedgerQuery {
        pub account: AccountWire,
        pub since: u64,
        pub until: u64,
    }
    /// 查账单的响应，是一批账本行。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct LedgerResponse {
        pub entries: Vec<LedgerLine>,
    }
    /// 导出格式。目前只有 JSON，未知格式无法反序列化。
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum ExportFormat {
        Json,
    }
    /// 导出与查询同一批行。不表示 PDF、邮件或对象存储。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ExportLedgerRequest {
        pub account: AccountWire,
        pub since: u64,
        pub until: u64,
        pub format: ExportFormat,
    }
    /// 导出结果。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ExportLedgerResponse {
        pub format: ExportFormat,
        pub entries: Vec<LedgerLine>,
    }

    /// 与上游账单核对的占位状态。有差异时不自动结算或释放。
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum DifferenceState {
        NoDifference,
        HasDifference,
    }
    /// 一条占位差异。不规定金额或处理规则。
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct DifferenceItem {
        pub id: String,
        pub state: DifferenceState,
    }
    /// 一次核对运行。不是挂起冻结的结算或释放，也不表示已经拿到上游账单。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct UpstreamCheck {
        pub id: String,
        pub state: DifferenceState,
        pub items: Vec<DifferenceItem>,
    }
    /// 启动一次核对。没有产品参数。
    #[allow(
        clippy::empty_structs_with_brackets,
        reason = "空对象才能拒绝额外的核对参数"
    )]
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct StartUpstreamCheck {}
    /// 按运行标识查询核对结果。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct LookupUpstreamCheck {
        pub id: String,
    }

    /// 待确认新价的状态。确认不表示一定生效。
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum ReviewState {
        Pending,
        Confirmed,
        Rejected,
    }
    /// 待确认新价的列表项，只有稳定标识和状态。不含候选售价或突变阈值。
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct PriceReview {
        pub id: String,
        pub state: ReviewState,
    }
    /// 待确认新价列表。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct PriceReviewList {
        pub items: Vec<PriceReview>,
    }
    /// 确认或驳回共用的动作正文。动作由路径区分。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct PriceReviewAction {
        pub id: String,
    }
}
