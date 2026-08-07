# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------

from nautilus_trader.adapters.polymarket.common.constants import POLYMARKET_VENUE
from nautilus_trader.adapters.polymarket.providers import PolymarketInstrumentProviderConfig
from nautilus_trader.config import LiveDataClientConfig
from nautilus_trader.config import LiveExecClientConfig
from nautilus_trader.config import NonNegativeInt
from nautilus_trader.config import PositiveFloat
from nautilus_trader.config import PositiveInt
from nautilus_trader.model.identifiers import Venue
from nautilus_trader.network import TransportBackend


class PolymarketDataClientConfig(LiveDataClientConfig, frozen=True):
    """
    Configuration for ``PolymarketDataClient`` instances.

    Parameters
    ----------
    instrument_config : PolymarketInstrumentProviderConfig, optional
        The Polymarket instrument provider config.
    venue : Venue, default POLYMARKET_VENUE
        The venue for the client.
    private_key : str, optional
        The private key for the wallet on the **Polygon** network.
        If ``None`` then will source the `POLYMARKET_PK` environment variable.
    signature_type : int, default 0 (EOA)
        The Polymarket signature type:
        - 0: EOA (Externally Owned Account)
        - 1: Email/Magic Wallet Proxy
        - 2: Browser Wallet Proxy
    funder : str, optional
        The wallet address (public key) on the **Polygon** network used for funding
        Polymarket collateral.
        If ``None`` then will source the `POLYMARKET_FUNDER` environment variable.
    api_key : str, optional
        The Polymarket API key.
        If ``None`` then will source the `POLYMARKET_API_KEY` environment variable.
    api_secret : str, optional
        The Polymarket API secret.
        If ``None`` then will source the `POLYMARKET_API_SECRET` environment variable.
    passphrase : str, optional
        The Polymarket API passphrase.
        If ``None`` then will source the `POLYMARKET_PASSPHRASE` environment variable.
    base_url_http : str, optional
        The HTTP client custom endpoint override.
    base_url_ws : str, optional
        The WebSocket client custom endpoint override.
    proxy_url : str, optional
        The proxy URL for HTTP and WebSocket transports.
    ws_connection_initial_delay_secs: PositiveFloat, default 5
        The delay (seconds) prior to the first websocket connection to allow initial subscriptions to arrive.
    ws_connection_delay_secs : PositiveFloat, default 0.1
        The delay (seconds) prior to making a new websocket connection to allow non-initial subscriptions to arrive.
    ws_max_subscriptions_per_connection : PositiveInt, default 200
        The maximum number of subscriptions per WebSocket connection (Polymarket limit is 500).
    book_recovery_snapshot_timeout_secs : PositiveInt, default 10
        The timeout (seconds) for receiving a replacement WebSocket snapshot.
    book_recovery_buffer_max_frames : PositiveInt, default 1024
        The maximum number of WebSocket frames buffered during book recovery.
    book_recovery_buffer_max_bytes : PositiveInt, default 4194304
        The maximum total size (bytes) of WebSocket frames buffered during book recovery.
    book_recovery_buffer_timeout_secs : PositiveInt, default 10
        The maximum time (seconds) WebSocket frames may remain buffered during book recovery.
    book_recovery_reconnect_backoff_secs : tuple[PositiveInt, ...], default (30, 60, 120, 240, 600)
        The reconnect recovery retry backoff schedule in seconds.
    book_recovery_rest_poll_interval_secs : PositiveInt, default 5
        The interval (seconds) between successful REST recovery polls.
    book_recovery_rest_poll_error_max_secs : PositiveInt, default 60
        The maximum REST recovery poll backoff (seconds) after an error.
    book_recovery_commit_timeout_secs : PositiveInt, default 10
        The maximum wait (seconds) for a managed-cache recovery commit acknowledgment.
    update_instruments_interval_mins: PositiveInt or None, default 60
        The interval (minutes) between updating Polymarket instruments.
    compute_effective_deltas : bool, default False
        If True, computes effective deltas by comparing old and new order book states,
        reducing snapshot size. This takes ~1 millisecond, so is not recommended for latency-sensitive strategies.
    drop_quotes_missing_side : bool, default True
        If True, drops QuoteTick messages when bid or ask prices are missing (can occur near market resolution).
        If False, uses boundary prices (0.001/0.999) with zero volume for missing sides.
    auto_load_missing_instruments : bool, default True
        If True, subscribe and request commands that reference an instrument not already
        in the cache will trigger an ad-hoc load via the instrument provider before
        proceeding. Concurrent misses within `auto_load_debounce_ms` are coalesced into
        a single batched `load_ids_async` call.
    auto_load_debounce_ms : PositiveInt, default 100
        The window (milliseconds) over which concurrent auto-load requests are batched.
    auto_load_max_retries : NonNegativeInt, default 12
        The maximum number of retry attempts on transient auto-load failures.
        Set to 0 to disable retry.
    auto_load_retry_delay_initial_secs : PositiveFloat, default 5.0
        The initial delay (seconds) between transient auto-load retries.
    auto_load_retry_delay_max_secs : PositiveFloat, default 15.0
        The maximum delay (seconds) between transient auto-load retries.
    resolve_poll_enabled : bool, default True
        If automatic post-expiry resolve polling is enabled.
    resolve_poll_interval_secs : PositiveInt, default 30
        The fixed interval (seconds) between automatic resolve poll cycles.
    resolve_poll_grace_secs : NonNegativeInt, default 10
        The grace period (seconds) after market expiry before automatic resolve
        polling becomes eligible.
    resolve_poll_max_wait_secs : PositiveInt, default 1800
        The maximum number of seconds to continue automatic resolve polling
        after expiry before leaving positions in a paused manual-recovery state.

    """

    instrument_config: PolymarketInstrumentProviderConfig | None = None
    venue: Venue = POLYMARKET_VENUE
    private_key: str | None = None
    signature_type: int = 0
    funder: str | None = None
    api_key: str | None = None
    api_secret: str | None = None
    passphrase: str | None = None
    base_url_http: str | None = None
    base_url_ws: str | None = None
    proxy_url: str | None = None
    transport_backend: TransportBackend | None = None
    ws_connection_initial_delay_secs: PositiveFloat = 5
    ws_connection_delay_secs: PositiveFloat = 0.1
    ws_max_subscriptions_per_connection: PositiveInt = 200
    book_recovery_snapshot_timeout_secs: PositiveInt = 10
    book_recovery_buffer_max_frames: PositiveInt = 1_024
    book_recovery_buffer_max_bytes: PositiveInt = 4 * 1024 * 1024
    book_recovery_buffer_timeout_secs: PositiveInt = 10
    book_recovery_reconnect_backoff_secs: tuple[PositiveInt, ...] = (30, 60, 120, 240, 600)
    book_recovery_rest_poll_interval_secs: PositiveInt = 5
    book_recovery_rest_poll_error_max_secs: PositiveInt = 60
    book_recovery_commit_timeout_secs: PositiveInt = 10
    update_instruments_interval_mins: PositiveInt | None = 60
    subscribe_new_markets: bool = False
    compute_effective_deltas: bool = False
    drop_quotes_missing_side: bool = True
    auto_load_missing_instruments: bool = True
    auto_load_debounce_ms: PositiveInt = 100
    auto_load_max_retries: NonNegativeInt = 12
    auto_load_retry_delay_initial_secs: PositiveFloat = 5.0
    auto_load_retry_delay_max_secs: PositiveFloat = 15.0
    resolve_poll_enabled: bool = True
    resolve_poll_interval_secs: PositiveInt = 30
    resolve_poll_grace_secs: NonNegativeInt = 10
    resolve_poll_max_wait_secs: PositiveInt = 1800


class PolymarketExecClientConfig(LiveExecClientConfig, frozen=True):
    """
    Configuration for ``PolymarketExecutionClient`` instances.

    Parameters
    ----------
    instrument_config : PolymarketInstrumentProviderConfig, optional
        The Polymarket instrument provider config.
    venue : Venue, default POLYMARKET_VENUE
        The venue for the client.
    private_key : str, optional
        The private key for the wallet on the **Polygon** network.
        If ``None`` then will source the `POLYMARKET_PK` environment variable.
    signature_type : int, default 0 (EOA)
        The Polymarket signature type:
        - 0: EOA (Externally Owned Account)
        - 1: Email/Magic Wallet Proxy
        - 2: Browser Wallet Proxy
    funder : str, optional
        The wallet address (public key) on the **Polygon** network used for funding
        Polymarket collateral.
        If ``None`` then will source the `POLYMARKET_FUNDER` environment variable.
    api_key : str, optional
        The Polymarket API key.
        If ``None`` then will source the `POLYMARKET_API_KEY` environment variable.
    api_secret : str, optional
        The Polymarket API secret.
        If ``None`` then will source the `POLYMARKET_API_SECRET` environment variable.
    passphrase : str, optional
        The Polymarket API passphrase.
        If ``None`` then will source the `POLYMARKET_PASSPHRASE` environment variable.
    base_url_http : str, optional
        The HTTP client custom endpoint override.
    base_url_ws : str, optional
        The WebSocket client custom endpoint override.
    base_url_data_api : str, optional
        The Data API custom endpoint override (default https://data-api.polymarket.com).
    proxy_url : str, optional
        The proxy URL for HTTP and WebSocket transports.
    ws_max_subscriptions_per_connection : PositiveInt, default 200
        The maximum number of subscriptions per WebSocket connection (Polymarket limit is 500).
    max_retries : PositiveInt, optional
        The maximum number of times a submit or cancel order request will be retried.
    retry_delay_initial_ms : PositiveInt, optional
        The initial delay (milliseconds) between retries. Short delays with frequent retries may result in account bans.
    retry_delay_max_ms : PositiveInt, optional
        The maximum delay (milliseconds) between retries.
    generate_order_history_from_trades : bool, default False
        If True, uses trades history to generate reports for orders which are no longer active.
        The Polymarket API only returns active orders and trades.
        This feature is experimental and is not currently recommended (leave set to False).
    log_raw_ws_messages : bool, default False
        If raw websocket messages should be logged with INFO level.
        Note: there will be a performance penalty parsing the JSON without an efficient msgspec decoder.
    ack_timeout_secs : PositiveFloat, default 5.0
        The timeout (seconds) to wait for order/trade acknowledgment from cache.

    """

    instrument_config: PolymarketInstrumentProviderConfig | None = None
    venue: Venue = POLYMARKET_VENUE
    private_key: str | None = None
    signature_type: int = 0
    funder: str | None = None
    api_key: str | None = None
    api_secret: str | None = None
    passphrase: str | None = None
    base_url_http: str | None = None
    base_url_ws: str | None = None
    base_url_data_api: str | None = None
    proxy_url: str | None = None
    transport_backend: TransportBackend | None = None
    ws_max_subscriptions_per_connection: PositiveInt = 200
    max_retries: PositiveInt | None = None
    retry_delay_initial_ms: PositiveInt | None = None
    retry_delay_max_ms: PositiveInt | None = None
    generate_order_history_from_trades: bool = False
    log_raw_ws_messages: bool = False
    ack_timeout_secs: PositiveFloat = 5.0
