//! Backend trait implemented by the node; the API layer holds no business logic.

use async_trait::async_trait;
use relia_types::{AccountId, ChallengeId, OrderId};

use crate::error::ApiError;
use crate::model::{
    AccountView, BarView, ChallengeView, ClosePositionRequest, DealerQueueView, DepositRequest,
    ExposureView, LoginRequest, LoginResponse, ModifyOrderRequest, OrderResult, OrderView,
    PlaceOrderRequest, PositionView, QuoteView, Session, StartChallengeRequest, SymbolView,
    WithdrawRequest,
};

/// Everything the HTTP adapter needs from the node.
#[async_trait]
pub trait Backend: Send + Sync + 'static {
    #[cfg(feature = "fresh-trace")]
    fn tracing_fresh_orders(&self) -> bool {
        false
    }
    #[cfg(feature = "fresh-trace")]
    fn record_order_http(&self, _request: u64, _marks: [std::time::Instant; 4]) {}
    async fn login(&self, request: &LoginRequest) -> Result<LoginResponse, ApiError>;
    async fn logout(&self, token: &str) -> Result<(), ApiError>;
    async fn authenticate(&self, token: &str) -> Result<Session, ApiError>;
    async fn list_symbols(&self) -> Vec<SymbolView>;
    async fn get_account(
        &self,
        session: &Session,
        account_id: AccountId,
    ) -> Result<AccountView, ApiError>;
    async fn get_positions(
        &self,
        session: &Session,
        account_id: AccountId,
    ) -> Result<Vec<PositionView>, ApiError>;
    async fn get_orders(
        &self,
        session: &Session,
        account_id: AccountId,
    ) -> Result<Vec<OrderView>, ApiError>;
    async fn get_quotes(
        &self,
        session: &Session,
        symbols: Option<&str>,
    ) -> Result<Vec<QuoteView>, ApiError>;
    async fn get_bars(
        &self,
        session: &Session,
        symbols: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<BarView>, ApiError>;
    async fn place_order(
        &self,
        session: &Session,
        request: PlaceOrderRequest,
        idempotency_key: &str,
    ) -> Result<OrderResult, ApiError>;
    async fn modify_order(
        &self,
        session: &Session,
        order_id: OrderId,
        request: ModifyOrderRequest,
        idempotency_key: &str,
    ) -> Result<OrderResult, ApiError>;
    async fn cancel_order(
        &self,
        session: &Session,
        order_id: OrderId,
        idempotency_key: &str,
    ) -> Result<OrderResult, ApiError>;
    async fn close_position(
        &self,
        session: &Session,
        account_id: AccountId,
        symbol: &str,
        request: ClosePositionRequest,
        idempotency_key: &str,
    ) -> Result<OrderResult, ApiError>;
    async fn deposit(
        &self,
        session: &Session,
        account_id: AccountId,
        request: DepositRequest,
        idempotency_key: &str,
    ) -> Result<AccountView, ApiError>;
    async fn withdraw(
        &self,
        session: &Session,
        account_id: AccountId,
        request: WithdrawRequest,
        idempotency_key: &str,
    ) -> Result<AccountView, ApiError>;
    async fn start_challenge(
        &self,
        session: &Session,
        account_id: AccountId,
        request: StartChallengeRequest,
        idempotency_key: &str,
    ) -> Result<ChallengeView, ApiError>;
    async fn list_challenges(
        &self,
        session: &Session,
        account_id: AccountId,
    ) -> Result<Vec<ChallengeView>, ApiError>;
    async fn get_challenge(
        &self,
        session: &Session,
        challenge_id: ChallengeId,
    ) -> Result<ChallengeView, ApiError>;
    async fn reset_challenge(
        &self,
        session: &Session,
        challenge_id: ChallengeId,
        idempotency_key: &str,
    ) -> Result<ChallengeView, ApiError>;
    async fn metrics(&self) -> String;
    async fn ready(&self) -> bool;
    async fn get_exposure(&self, session: &Session) -> Result<Vec<ExposureView>, ApiError>;
    async fn get_dealer_queue(&self, session: &Session) -> Result<Vec<DealerQueueView>, ApiError>;
    async fn export_personal_data(&self, session: &Session) -> Result<serde_json::Value, ApiError>;
    async fn erase_personal_data(&self, session: &Session) -> Result<serde_json::Value, ApiError>;
    /// Record one HTTP request completion for edge metrics.
    fn record_http_request(&self, _route: &str, _status: u16, _duration_micros: u64) {}
    /// Record one edge rate-limit rejection.
    fn record_rate_limited(&self) {}
    /// Record one recent-bar cache hit/miss.
    fn record_bar_cache(&self, _hit: bool) {}
}
