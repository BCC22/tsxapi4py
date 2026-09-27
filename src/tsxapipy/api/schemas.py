# tsxapipy/api/schemas.py
"""
Pydantic models for API request payloads and response structures.
"""
from datetime import datetime
from enum import Enum, IntEnum
from typing import List, Optional, Any, Dict, Union, Literal # Literal is already imported
from pydantic import BaseModel, Field, validator, model_validator # validator is V1, field_validator for V2 field specific

# --- Common Base Models ---

class BaseRequestModel(BaseModel):
    """Base model for API requests to enforce common configurations."""
    class Config:
        populate_by_name = True 
        # extra = 'forbid' 

class BaseResponseModel(BaseModel):
    """Base model for API responses, assuming a common 'success' field."""
    success: bool
    error_message: Optional[str] = Field(None, alias="errorMessage")
    error_code: Optional[Any] = Field(None, alias="errorCode") 

    class Config:
        populate_by_name = True
        # extra = 'ignore' 


# --- Authentication Models ---

class AuthLoginKeyRequest(BaseRequestModel):
    user_name: str = Field(..., alias="userName")
    api_key: str = Field(..., alias="apiKey", repr=False)  # credential: never in repr (MMF_SDK_CONFIG_EXPLICIT_1)

class AuthLoginAppRequest(BaseRequestModel):
    user_name: str = Field(..., alias="userName")
    password: str = Field(..., repr=False)  # credential: never in repr (MMF_SDK_CONFIG_EXPLICIT_1)
    app_id: str = Field(..., alias="appId")
    verify_key: str = Field(..., alias="verifyKey", repr=False)  # credential: never in repr

class AuthResponse(BaseResponseModel):
    token: Optional[str] = Field(None, repr=False)  # session token: never in repr (MMF_SDK_CONFIG_EXPLICIT_1)

class AuthValidateResponse(BaseResponseModel):
    new_token: Optional[str] = Field(None, alias="newToken", repr=False)  # session token: never in repr


# --- Account Models ---

class AccountSearchRequest(BaseRequestModel):
    only_active_accounts: bool = Field(True, alias="onlyActiveAccounts")

class Account(BaseModel): 
    id: int 
    name: Optional[str] = None
    balance: Optional[float] = None 
    can_trade: Optional[bool] = Field(None, alias="canTrade")
    is_visible: Optional[bool] = Field(None, alias="isVisible")
    
    class Config:
        populate_by_name = True

class AccountSearchResponse(BaseResponseModel):
    accounts: List[Account] = []


# --- Contract Models ---

class ContractSearchRequest(BaseRequestModel):
    search_text: str = Field(..., alias="searchText")
    live: bool = False

class ContractSearchByIdRequest(BaseRequestModel):
    contract_id: str = Field(..., alias="contractId")

class Contract(BaseModel): 
    id: str 
    name: Optional[str] = None
    description: Optional[str] = None
    tick_size: Optional[float] = Field(None, alias="tickSize")
    tick_value: Optional[float] = Field(None, alias="tickValue")
    currency: Optional[str] = None
    instrument_id: Optional[int] = Field(None, alias="instrumentId") 
    
    class Config:
        populate_by_name = True

class ContractSearchResponse(BaseResponseModel):
    contracts: List[Contract] = []


# --- Historical Data Models ---

class HistoricalBarsRequest(BaseRequestModel):
    account_id: Optional[int] = Field(None, alias="accountId") # <--- ADDED
    contract_id: Union[str, int] = Field(..., alias="contractId") 
    live: bool = False
    start_time: str = Field(..., alias="startTime") 
    end_time: str = Field(..., alias="endTime")   
    unit: int
    unit_number: int = Field(..., alias="unitNumber")
    limit: int
    include_partial_bar: bool = Field(False, alias="includePartialBar")

class BarData(BaseModel): 
    t: datetime 
    o: float    
    h: float    
    l: float    
    c: float    
    v: float    

    # For Pydantic V2, prefer @field_validator for specific fields if complex logic needed.
    # Pydantic V2 automatically tries to parse ISO strings to datetime for datetime fields.
    # This @validator might be redundant or could be more specific if needed.
    @validator('t', pre=True, allow_reuse=True) # allow_reuse=True is good practice
    def parse_timestamp(cls, value):
        if isinstance(value, str):
            return value # Pydantic will handle parsing
        # Can add more robust parsing here if API sometimes sends non-standard strings
        return value 

class HistoricalBarsResponse(BaseResponseModel):
    bars: List[BarData] = []


# --- Order Models ---
# ORDER_TYPES_MAP: 1=LIMIT, 2=MARKET, 4=STOP, 5=TRAILING_STOP
# ORDER_SIDES_MAP: 0=BUY, 1=SELL

class OrderBase(BaseRequestModel):
    account_id: int = Field(..., alias="accountId")
    contract_id: str = Field(..., alias="contractId")
    type: int
    side: int # 0 for Buy, 1 for Sell
    size: int = Field(gt=0) 
    custom_tag: Optional[str] = Field(None, alias="customTag")
    linked_order_id: Optional[int] = Field(None, alias="linkedOrderld") # Alias for 'linkedOrderId'

class PlaceMarketOrderRequest(OrderBase):
    type: Literal[2] = 2

class PlaceLimitOrderRequest(OrderBase):
    type: Literal[1] = 1
    limit_price: float = Field(..., alias="limitPrice", gt=0)

class PlaceStopOrderRequest(OrderBase):  # TopstepX API: 4=Stop (3 is invalid)
    type: Literal[4] = 4
    stop_price: float = Field(..., alias="stopPrice", gt=0)

# If TRAILING_STOP is type 5, and you want to support it directly:
class PlaceTrailingStopOrderRequest(OrderBase):
    type: Literal[5] = 5
    trail_price: float = Field(..., alias="trailPrice", gt=0) # Or trailOffset, check API docs carefully

class OrderPlacementResponse(BaseResponseModel):
    order_id: Optional[int] = Field(None, alias="orderId")

class CancelOrderRequest(BaseRequestModel):
    account_id: int = Field(..., alias="accountId")
    order_id: int = Field(..., alias="orderId")

class CancelOrderResponse(BaseResponseModel): 
    pass

class CancelState(str, Enum):
    """State model for broker-state-confirmed cancellation results."""
    CONFIRMED = "CANCEL_CONFIRMED"
    UNCONFIRMED = "CANCEL_UNCONFIRMED"
    FAILED = "CANCEL_FAILED"
    RACE_LOST_FILLED = "CANCEL_RACE_LOST_FILLED"

class CancelResult(BaseModel):
    """Cancellation outcome where state is the only safety decision field."""
    state: CancelState
    order_id: int
    account_id: int
    cancel_response: Optional[CancelOrderResponse] = None
    readback_source: Optional[str] = None
    readback_order_status: Optional[int] = None
    reason: str
    error: Optional[str] = None

class ModifyOrderRequest(BaseRequestModel):
    account_id: int = Field(..., alias="accountId")
    order_id: int = Field(..., alias="orderId") 
    size: Optional[int] = Field(None, gt=0)
    limit_price: Optional[float] = Field(None, alias="limitPrice", gt=0)
    stop_price: Optional[float] = Field(None, alias="stopPrice", gt=0)
    trail_price: Optional[float] = Field(None, alias="trailPrice", gt=0)
    
    @model_validator(mode='before')
    @classmethod # model_validator in Pydantic v2 should be a classmethod if mode='before'
    def check_at_least_one_modifiable_field(cls, values: Dict[str, Any]) -> Dict[str, Any]:
        modifiable_fields = {'size', 'limit_price', 'stop_price', 'trail_price'}
        # Check if any of the modifiable fields are present and not None in the input data
        if not any(values.get(field) is not None for field in modifiable_fields):
            raise ValueError("At least one modifiable field (size, limitPrice, stopPrice, trailPrice) must be provided for order modification.")
        return values

class ModifyOrderResponse(BaseResponseModel): 
    pass

class OrderSearchRequest(BaseRequestModel):
    account_id: int = Field(..., alias="accountId")
    start_timestamp: str = Field(..., alias="startTimestamp") 
    end_timestamp: Optional[str] = Field(None, alias="endTimestamp") 

class SearchOpenOrdersRequest(BaseRequestModel):
    account_id: int = Field(..., alias="accountId")

class OrderDetails(BaseModel): 
    id: int
    status: Optional[int] = None 
    contract_id: Optional[str] = Field(None, alias="contractId")
    type: Optional[int] = None
    side: Optional[int] = None
    size: Optional[int] = None
    cum_quantity: Optional[int] = Field(None, alias="cumQuantity")
    avg_px: Optional[float] = Field(None, alias="avgPx")
    limit_price: Optional[float] = Field(None, alias="limitPrice")
    stop_price: Optional[float] = Field(None, alias="stopPrice")
    leaves_quantity: Optional[int] = Field(None, alias="leavesQuantity")
    creation_timestamp: Optional[datetime] = Field(None, alias="creationTimestamp")
    update_timestamp: Optional[datetime] = Field(None, alias="updateTimestamp")
    
    class Config:
        populate_by_name = True

class OrderSearchResponse(BaseResponseModel):
    orders: List[OrderDetails] = []

class SearchOpenOrdersResponse(BaseResponseModel):
    orders: List[OrderDetails] = []


# --- Position Models ---

class CloseContractPositionRequest(BaseRequestModel):
    account_id: int = Field(..., alias="accountId")
    contract_id: str = Field(..., alias="contractId")

class PartialCloseContractPositionRequest(CloseContractPositionRequest):
    size: int = Field(..., gt=0) 

class PositionManagementResponse(BaseResponseModel): 
    message: Optional[str] = None

class SearchOpenPositionsRequest(BaseRequestModel):
    account_id: int = Field(..., alias="accountId")

class Position(BaseModel): 
    account_id: Optional[int] = Field(None, alias="accountId") 
    contract_id: Optional[str] = Field(None, alias="contractId")
    size: Optional[int] = None
    average_price: Optional[float] = Field(None, alias="averagePrice")
    unrealized_pnl: Optional[float] = Field(None, alias="unrealizedPnl")
    
    class Config:
        populate_by_name = True

class SearchOpenPositionsResponse(BaseResponseModel):
    positions: List[Position] = []


# --- Trade Models ---

class TradeSearchRequest(BaseRequestModel):
    account_id: int = Field(..., alias="accountId")
    start_timestamp: str = Field(..., alias="startTimestamp") 
    end_timestamp: Optional[str] = Field(None, alias="endTimestamp") 

class Trade(BaseModel): 
    id: int 
    order_id: Optional[int] = Field(None, alias="orderId")
    contract_id: Optional[str] = Field(None, alias="contractId")
    creation_timestamp: Optional[datetime] = Field(None, alias="creationTimestamp")
    price: Optional[float] = None
    size: Optional[int] = None
    side: Optional[int] = None 
    profit_and_loss: Optional[float] = Field(None, alias="profitAndLoss")
    
    class Config:
        populate_by_name = True

class TradeSearchResponse(BaseResponseModel):
    trades: List[Trade] = []

# --- Generic Success/Failure Response (if needed for simple endpoints) ---
class GenericSuccessResponse(BaseResponseModel):
    message: Optional[str] = None

# =============================================================================
# M1.2d ratified amendment models (PREBUILD LF 926e2ee7…)
# requires-python >=3.8; typing.Union/FrozenSet/Tuple; ConfigDict; extra=forbid.
# =============================================================================

from typing import FrozenSet, Mapping, Sequence, Tuple  # noqa: E402
from datetime import timezone  # noqa: E402

from pydantic import ConfigDict, field_validator  # noqa: E402


class OrderSide(IntEnum):
    Bid = 0
    Ask = 1


class OrderType(IntEnum):
    Unknown = 0
    Limit = 1
    Market = 2
    StopLimit = 3
    Stop = 4
    TrailingStop = 5
    JoinBid = 6
    JoinAsk = 7


class OrderStatus(IntEnum):
    None_ = 0
    Open = 1
    Filled = 2
    Cancelled = 3
    Expired = 4
    Rejected = 5
    Pending = 6
    PendingCancellation = 7
    Suspended = 8


class PlaceOrderErrorCode(IntEnum):
    Success = 0
    AccountNotFound = 1
    OrderRejected = 2
    InsufficientFunds = 3
    AccountViolation = 4
    OutsideTradingHours = 5
    OrderPending = 6
    UnknownError = 7
    ContractNotFound = 8
    ContractNotActive = 9
    AccountRejected = 10


class ModifyOrderErrorCode(IntEnum):
    Success = 0
    AccountNotFound = 1
    OrderNotFound = 2
    Rejected = 3
    Pending = 4
    UnknownError = 5
    AccountRejected = 6
    ContractNotFound = 7


class SearchOrderErrorCode(IntEnum):
    Success = 0
    AccountNotFound = 1


class OrderSortField(IntEnum):
    CreatedAt = 0
    Id = 1


class SortDirection(IntEnum):
    Asc = 0
    Desc = 1


class PlaceOrderBracket(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)
    ticks: int = Field(..., alias="ticks")
    type: OrderType = Field(..., alias="type")


class PlaceOrderRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)
    account_id: int = Field(..., alias="accountId")
    contract_id: str = Field(..., alias="contractId")
    type: OrderType = Field(..., alias="type")
    side: OrderSide = Field(..., alias="side")
    size: int = Field(..., alias="size")
    limit_price: Optional[float] = Field(None, alias="limitPrice")
    stop_price: Optional[float] = Field(None, alias="stopPrice")
    trail_price: Optional[float] = Field(None, alias="trailPrice")
    custom_tag: Optional[str] = Field(None, alias="customTag")
    stop_loss_bracket: Optional[PlaceOrderBracket] = Field(None, alias="stopLossBracket")
    take_profit_bracket: Optional[PlaceOrderBracket] = Field(None, alias="takeProfitBracket")


class NativeBracketMarketRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)
    account_id: int = Field(..., alias="accountId")
    contract_id: str = Field(..., alias="contractId")
    side: OrderSide = Field(..., alias="side")
    size: int = Field(..., alias="size", gt=0)
    custom_tag: str = Field(..., alias="customTag", min_length=1)
    stop_loss_bracket: PlaceOrderBracket = Field(..., alias="stopLossBracket")
    take_profit_bracket: PlaceOrderBracket = Field(..., alias="takeProfitBracket")
    type: Literal[OrderType.Market] = Field(OrderType.Market, alias="type")


class NativeBracketLimitRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)
    account_id: int = Field(..., alias="accountId")
    contract_id: str = Field(..., alias="contractId")
    side: OrderSide = Field(..., alias="side")
    size: int = Field(..., alias="size", gt=0)
    limit_price: float = Field(..., alias="limitPrice")
    custom_tag: str = Field(..., alias="customTag", min_length=1)
    stop_loss_bracket: PlaceOrderBracket = Field(..., alias="stopLossBracket")
    take_profit_bracket: PlaceOrderBracket = Field(..., alias="takeProfitBracket")
    type: Literal[OrderType.Limit] = Field(OrderType.Limit, alias="type")


NativeBracketRequest = Union[NativeBracketMarketRequest, NativeBracketLimitRequest]


class PlaceOrderResponse(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)
    success: bool = Field(..., alias="success")
    error_code: PlaceOrderErrorCode = Field(..., alias="errorCode")
    error_message: Optional[str] = Field(None, alias="errorMessage")
    order_id: Optional[int] = Field(None, alias="orderId")


class ModifyOrderResponseTyped(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)
    success: bool = Field(..., alias="success")
    error_code: ModifyOrderErrorCode = Field(..., alias="errorCode")
    error_message: Optional[str] = Field(None, alias="errorMessage")


class OutcomeState(str, Enum):
    ACCEPTED = "ACCEPTED"
    REJECTED = "REJECTED"
    OUTCOME_UNKNOWN = "OUTCOME_UNKNOWN"


class OrderPlacementOutcome(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    state: OutcomeState
    request_sent: bool
    response_received: bool
    order_id: Optional[int] = None
    error_code: Optional[int] = None
    error_message: Optional[str] = None
    transport_classification: Optional[str] = None
    parse_ok: bool


class OrderModifyOutcome(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    state: OutcomeState
    request_sent: bool
    response_received: bool
    account_id: int
    order_id: int
    error_code: Optional[int] = None
    error_message: Optional[str] = None
    transport_classification: Optional[str] = None
    parse_ok: bool


class GatewayOrderFilter(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)
    account_id: int = Field(..., alias="accountId")
    statuses: Optional[List[OrderStatus]] = Field(None, alias="statuses")
    contract_id: Optional[str] = Field(None, alias="contractId")
    created_after: Optional[datetime] = Field(None, alias="createdAfter")
    created_before: Optional[datetime] = Field(None, alias="createdBefore")

    @field_validator("created_after", "created_before")
    @classmethod
    def _require_timezone_aware_utc(cls, value: Optional[datetime]) -> Optional[datetime]:
        """V2 datetime filters must be timezone-aware; normalize to UTC."""
        if value is None:
            return None
        if value.tzinfo is None or value.tzinfo.utcoffset(value) is None:
            raise ValueError(
                "createdAfter/createdBefore must be timezone-aware (UTC required)"
            )
        return value.astimezone(timezone.utc)


class SearchOrdersQueryRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)
    filter: GatewayOrderFilter = Field(..., alias="filter")
    page_size: Optional[int] = Field(None, alias="pageSize")
    page_offset: Optional[int] = Field(None, alias="pageOffset")
    sort_by: Optional[OrderSortField] = Field(None, alias="sortBy")
    sort_direction: Optional[SortDirection] = Field(None, alias="sortDirection")
    include_total_count: Optional[bool] = Field(None, alias="includeTotalCount")


class OrderModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)
    id: int = Field(..., alias="id")
    account_id: int = Field(..., alias="accountId")
    contract_id: str = Field(..., alias="contractId")
    symbol_id: str = Field(..., alias="symbolId")
    creation_timestamp: datetime = Field(..., alias="creationTimestamp")
    update_timestamp: datetime = Field(..., alias="updateTimestamp")
    status: OrderStatus = Field(..., alias="status")
    type: OrderType = Field(..., alias="type")
    side: OrderSide = Field(..., alias="side")
    size: int = Field(..., alias="size")
    fill_volume: int = Field(..., alias="fillVolume")
    limit_price: Optional[float] = Field(None, alias="limitPrice")
    stop_price: Optional[float] = Field(None, alias="stopPrice")
    filled_price: Optional[float] = Field(None, alias="filledPrice")
    custom_tag: Optional[str] = Field(None, alias="customTag")
    trail_distance: Optional[int] = Field(None, alias="trailDistance")
    trail_price: Optional[float] = Field(None, alias="trailPrice")
    parent_order_id: Optional[int] = Field(None, alias="parentOrderId")
    linked_order_id: Optional[int] = Field(None, alias="linkedOrderId")

    @model_validator(mode="before")
    @classmethod
    def _dual_read_linked_order_id(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        canonical = data.get("linkedOrderId", data.get("linked_order_id"))
        legacy = data.get("linkedOrderld")
        if canonical is not None and legacy is not None and canonical != legacy:
            raise ValueError("conflicting linkedOrderId and linkedOrderld values")
        out = dict(data)
        if canonical is None and legacy is not None:
            out["linkedOrderId"] = legacy
        out.pop("linkedOrderld", None)
        return out


class SearchOrdersQueryResponse(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)
    success: bool = Field(..., alias="success")
    error_code: SearchOrderErrorCode = Field(..., alias="errorCode")
    error_message: Optional[str] = Field(None, alias="errorMessage")
    orders: Optional[List[OrderModel]] = Field(None, alias="orders")
    total_count: Optional[int] = Field(None, alias="totalCount")


class CompletenessAssessment(str, Enum):
    UNKNOWN = "UNKNOWN"
    STATIC_COMPLETE_EMPTY = "STATIC_COMPLETE_EMPTY"
    # Nonempty completeness is never certified by this single-response helper.
    # Only query_orders_v2_paginated may certify a nonempty COMPLETE collection.


def assess_search_orders_completeness(response: SearchOrdersQueryResponse) -> CompletenessAssessment:
    """Fail-closed single-response completeness.

    Only STATIC_COMPLETE_EMPTY is certifiable here (explicit [] and totalCount==0).
    Any nonempty orders list — even when totalCount matches page length — is UNKNOWN.
    """
    if response.orders is None:
        return CompletenessAssessment.UNKNOWN
    if response.total_count is None:
        return CompletenessAssessment.UNKNOWN
    if response.success is not True:
        return CompletenessAssessment.UNKNOWN
    if response.error_code != SearchOrderErrorCode.Success:
        return CompletenessAssessment.UNKNOWN
    if response.total_count < 0:
        return CompletenessAssessment.UNKNOWN
    if response.orders == [] and response.total_count == 0:
        return CompletenessAssessment.STATIC_COMPLETE_EMPTY
    return CompletenessAssessment.UNKNOWN


class ModifyBracketStopRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)
    account_id: int = Field(..., alias="accountId")
    order_id: int = Field(..., alias="orderId")
    stop_price: float = Field(..., alias="stopPrice")


class StatusNamespaceId(str, Enum):
    PROJECTX_API_STATUS = "PROJECTX_API_STATUS"
    ORDER_HANDLER_STATUS = "ORDER_HANDLER_STATUS"
    USERHUB_ORDER_STATUS = "USERHUB_ORDER_STATUS"
    V2_QUERY_CONTRACT_STATUS = "V2_QUERY_CONTRACT_STATUS"


class OrderStatusObservation(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    parsed_order: Optional[OrderModel]
    status_raw: Union[int, str]
    status_namespace_id: StatusNamespaceId
    observed_at_utc: datetime
    source_endpoint: str


def observe_v2_order(order: OrderModel, observed_at_utc: datetime) -> OrderStatusObservation:
    return OrderStatusObservation(
        parsed_order=order,
        status_raw=int(order.status),
        status_namespace_id=StatusNamespaceId.V2_QUERY_CONTRACT_STATUS,
        observed_at_utc=observed_at_utc,
        source_endpoint="/api/Order/v2/query",
    )


def observe_legacy_search_order(order: OrderModel, observed_at_utc: datetime) -> OrderStatusObservation:
    return OrderStatusObservation(
        parsed_order=order,
        status_raw=int(order.status),
        status_namespace_id=StatusNamespaceId.PROJECTX_API_STATUS,
        observed_at_utc=observed_at_utc,
        source_endpoint="/api/Order/search",
    )


def observe_userhub_order(
    payload: Mapping[str, Any],
    status_raw: Union[int, str],
    observed_at_utc: datetime,
) -> OrderStatusObservation:
    _ = payload
    return OrderStatusObservation(
        parsed_order=None,
        status_raw=status_raw,
        status_namespace_id=StatusNamespaceId.USERHUB_ORDER_STATUS,
        observed_at_utc=observed_at_utc,
        source_endpoint="UserHub.GatewayUserOrder",
    )


class SubscriptionState(str, Enum):
    NOT_REQUESTED = "NOT_REQUESTED"
    PENDING = "PENDING"
    SENT_UNVERIFIED = "SENT_UNVERIFIED"
    ACTIVE_ACKNOWLEDGED = "ACTIVE_ACKNOWLEDGED"
    GAP = "GAP"
    ABANDONED = "ABANDONED"


class UserHubLivenessSnapshot(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    connection_state: Any
    subscription_state: SubscriptionState
    observed_at_utc: datetime
    state_change_monotonic_ns: int
    keepalive_interval_s: Optional[float] = None
    reconnect_generation: int


class PaginationResultState(str, Enum):
    COMPLETE = "COMPLETE"
    UNKNOWN = "UNKNOWN"


class PaginationTraversalResult(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    state: PaginationResultState
    orders: Tuple[OrderModel, ...]
    total_count: Optional[int] = None
    pages_consumed: int
    reason: Optional[str] = None


PLACE_REJECT_CODES = frozenset(
    [
        PlaceOrderErrorCode.AccountNotFound,
        PlaceOrderErrorCode.OrderRejected,
        PlaceOrderErrorCode.InsufficientFunds,
        PlaceOrderErrorCode.AccountViolation,
        PlaceOrderErrorCode.OutsideTradingHours,
        PlaceOrderErrorCode.ContractNotFound,
        PlaceOrderErrorCode.ContractNotActive,
        PlaceOrderErrorCode.AccountRejected,
    ]
)

MODIFY_REJECT_CODES = frozenset(
    [
        ModifyOrderErrorCode.AccountNotFound,
        ModifyOrderErrorCode.OrderNotFound,
        ModifyOrderErrorCode.Rejected,
        ModifyOrderErrorCode.AccountRejected,
        ModifyOrderErrorCode.ContractNotFound,
    ]
)
