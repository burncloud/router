pub mod model {
    use billing::model::{Direction, Entry, EntryRef, LedgerAccount};
    use kernel::model::{KeyId, RequestId, UnixMillis};
    use serde::{Deserialize, Serialize};

    use crate::{AccountWire, CreditIdWire, ErrorCode, KeyIdWire, MoneyWire};

    /// 账本方向，对齐 `Direction`。
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum LedgerDirection {
        /// 借方分录。
        Debit,
        /// 贷方分录。
        Credit,
    }
    /// 分录引用。只有现有的请求或入账单号，不含发票号。
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum EntryRefWire {
        /// 关联请求标识。
        Request(String),
        /// 关联入账单号。
        Credit(String),
    }
    /// 账本科目，对齐 `LedgerAccount`。不含渠道或价格版本。
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum LedgerAccountWire {
        /// 账户可用余额科目。
        Available(AccountWire),
        /// 账户冻结余额科目。
        Held(AccountWire),
        /// 平台收入科目。
        Revenue,
        /// 资金入账科目。
        Funding,
    }
    /// 一条账本行，字段对齐现有 `Entry`。不含渠道、官网价、折扣、售价版本或税务字段。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct LedgerLine {
        /// 分录关联的请求或入账单号。
        pub reference: EntryRefWire,
        /// 分录记账科目。
        pub account: LedgerAccountWire,
        /// 触发分录的 API key 标识（如适用）。
        pub key_id: Option<KeyIdWire>,
        /// 分录借贷方向。
        pub direction: LedgerDirection,
        /// 分录金额。
        pub amount: MoneyWire,
        /// 记账时间（Unix 毫秒时间戳）。
        pub at: u64,
    }
    impl TryFrom<Entry> for LedgerLine {
        type Error = ErrorCode;
        fn try_from(value: Entry) -> Result<Self, Self::Error> {
            Ok(Self {
                reference: match value.reference {
                    EntryRef::Request(id) => EntryRefWire::Request(id.0),
                    EntryRef::Credit(id) => EntryRefWire::Credit(id.0),
                    _ => return Err(ErrorCode::Storage),
                },
                account: match value.account {
                    LedgerAccount::Available(account) => {
                        LedgerAccountWire::Available(account.into())
                    }
                    LedgerAccount::Held(account) => LedgerAccountWire::Held(account.into()),
                    LedgerAccount::Revenue => LedgerAccountWire::Revenue,
                    LedgerAccount::Funding => LedgerAccountWire::Funding,
                    _ => return Err(ErrorCode::Storage),
                },
                key_id: value.key.map(KeyIdWire::from),
                direction: match value.direction {
                    Direction::Debit => LedgerDirection::Debit,
                    Direction::Credit => LedgerDirection::Credit,
                    _ => return Err(ErrorCode::Storage),
                },
                amount: value.amount.try_into()?,
                at: value.at.0,
            })
        }
    }
    impl TryFrom<LedgerLine> for Entry {
        type Error = ErrorCode;

        fn try_from(value: LedgerLine) -> Result<Self, Self::Error> {
            let reference = match value.reference {
                EntryRefWire::Request(id) => EntryRef::Request(RequestId::new(id)),
                EntryRefWire::Credit(id) => EntryRef::Credit(CreditIdWire(id).to_credit()?),
            };
            Ok(Self::new(
                reference,
                match value.account {
                    LedgerAccountWire::Available(account) => {
                        LedgerAccount::Available(account.into())
                    }
                    LedgerAccountWire::Held(account) => LedgerAccount::Held(account.into()),
                    LedgerAccountWire::Revenue => LedgerAccount::Revenue,
                    LedgerAccountWire::Funding => LedgerAccount::Funding,
                },
                value.key_id.map(KeyId::from),
                match value.direction {
                    LedgerDirection::Debit => Direction::Debit,
                    LedgerDirection::Credit => Direction::Credit,
                },
                value.amount.into(),
                UnixMillis::new(value.at),
                None,
            ))
        }
    }
    /// 按账户和时间范围查账单。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct LedgerQuery {
        /// 待查询的账户标识。
        pub account: AccountWire,
        /// 查询起始时间（Unix 毫秒时间戳）。
        pub since: u64,
        /// 查询截止时间（Unix 毫秒时间戳）。
        pub until: u64,
    }
    /// 查账单的响应，是一批账本行。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct LedgerResponse {
        /// 查询命中的账本分录列表。
        pub entries: Vec<LedgerLine>,
    }
    /// 导出格式。目前只有 JSON，未知格式无法反序列化。
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum ExportFormat {
        /// JSON 导出格式。
        Json,
    }
    /// 导出与查询同一批行。不表示 PDF、邮件或对象存储。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ExportLedgerRequest {
        /// 待导出的账户标识。
        pub account: AccountWire,
        /// 导出起始时间（Unix 毫秒时间戳）。
        pub since: u64,
        /// 导出截止时间（Unix 毫秒时间戳）。
        pub until: u64,
        /// 期望的导出格式。
        pub format: ExportFormat,
    }
    /// 导出结果。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ExportLedgerResponse {
        /// 实际导出的格式。
        pub format: ExportFormat,
        /// 导出的账本分录列表。
        pub entries: Vec<LedgerLine>,
    }

    /// 与上游账单核对的占位状态。有差异时不自动结算或释放。
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum DifferenceState {
        /// 核对无差异。
        NoDifference,
        /// 核对存在差异。
        HasDifference,
    }
    /// 一条占位差异。不规定金额或处理规则。
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct DifferenceItem {
        /// 差异项稳定标识。
        pub id: String,
        /// 该差异项的核对状态。
        pub state: DifferenceState,
    }
    /// 一次核对运行。不是挂起冻结的结算或释放，也不表示已经拿到上游账单。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct UpstreamCheck {
        /// 核对运行标识。
        pub id: String,
        /// 本次核对的汇总状态。
        pub state: DifferenceState,
        /// 本次核对产出的差异项列表。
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
        /// 待查询的核对运行标识。
        pub id: String,
    }

    /// 待确认新价的状态。确认不表示一定生效。
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum ReviewState {
        /// 等待运营审核确认。
        Pending,
        /// 已确认的新价。
        Confirmed,
        /// 已驳回的新价。
        Rejected,
    }
    /// 待确认新价的列表项，只有稳定标识和状态。不含候选售价或突变阈值。
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct PriceReview {
        /// 新价审核项稳定标识。
        pub id: String,
        /// 当前审核状态。
        pub state: ReviewState,
    }
    /// 待确认新价列表。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct PriceReviewList {
        /// 待确认新价条目列表。
        pub items: Vec<PriceReview>,
    }
    /// 确认或驳回共用的动作正文。动作由路径区分。
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct PriceReviewAction {
        /// 待确认或驳回的新价审核项标识。
        pub id: String,
    }
}
