//! Backend trait implemented by the node; the API layer holds no business logic.

use relia_types::AccountId;

use crate::error::ApiError;
use crate::model::{
    AccountView, ClosePositionRequest, DepositRequest, LoginRequest, LoginResponse, OrderResult,
    OrderView, PlaceOrderRequest, PositionView, QuoteView, Session, SymbolView, WithdrawRequest,
};

/// Everything the HTTP adapter needs from the node.
pub trait Backend: Send + Sync + 'static {
    fn login(&self, request: &LoginRequest) -> Result<LoginResponse, ApiError>;
    fn logout(&self, token: &str) -> Result<(), ApiError>;
    fn authenticate(&self, token: &str) -> Result<Session, ApiError>;
    fn list_symbols(&self) -> Vec<SymbolView>;
    fn get_account(
        &self,
        session: &Session,
        account_id: AccountId,
    ) -> Result<AccountView, ApiError>;
    fn get_positions(
        &self,
        session: &Session,
        account_id: AccountId,
    ) -> Result<Vec<PositionView>, ApiError>;
    fn get_orders(
        &self,
        session: &Session,
        account_id: AccountId,
    ) -> Result<Vec<OrderView>, ApiError>;
    fn get_quotes(
        &self,
        session: &Session,
        symbols: Option<&str>,
    ) -> Result<Vec<QuoteView>, ApiError>;
    fn place_order(
        &self,
        session: &Session,
        request: PlaceOrderRequest,
        idempotency_key: &str,
    ) -> Result<OrderResult, ApiError>;
    fn close_position(
        &self,
        session: &Session,
        account_id: AccountId,
        symbol: &str,
        request: ClosePositionRequest,
        idempotency_key: &str,
    ) -> Result<OrderResult, ApiError>;
    fn deposit(
        &self,
        session: &Session,
        account_id: AccountId,
        request: DepositRequest,
        idempotency_key: &str,
    ) -> Result<AccountView, ApiError>;
    fn withdraw(
        &self,
        session: &Session,
        account_id: AccountId,
        request: WithdrawRequest,
        idempotency_key: &str,
    ) -> Result<AccountView, ApiError>;
    fn metrics(&self) -> String;
    fn ready(&self) -> bool;
}
