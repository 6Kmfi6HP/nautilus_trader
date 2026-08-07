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

from nautilus_trader.adapters.polymarket.config import PolymarketDataClientConfig


BOOK_RECOVERY_DEFAULTS = {
    "book_recovery_snapshot_timeout_secs": 10,
    "book_recovery_buffer_max_frames": 1_024,
    "book_recovery_buffer_max_bytes": 4 * 1024 * 1024,
    "book_recovery_buffer_timeout_secs": 10,
    "book_recovery_reconnect_backoff_secs": (30, 60, 120, 240, 600),
    "book_recovery_rest_poll_interval_secs": 5,
    "book_recovery_rest_poll_error_max_secs": 60,
    "book_recovery_commit_timeout_secs": 10,
}


def test_book_recovery_defaults_are_backward_compatible() -> None:
    config = PolymarketDataClientConfig.parse(b"{}")

    assert {
        field: getattr(config, field) for field in BOOK_RECOVERY_DEFAULTS
    } == BOOK_RECOVERY_DEFAULTS


def test_book_recovery_overrides_round_trip_through_json() -> None:
    overrides = {
        "book_recovery_snapshot_timeout_secs": 11,
        "book_recovery_buffer_max_frames": 2_048,
        "book_recovery_buffer_max_bytes": 8 * 1024 * 1024,
        "book_recovery_buffer_timeout_secs": 12,
        "book_recovery_reconnect_backoff_secs": (1, 3, 7),
        "book_recovery_rest_poll_interval_secs": 6,
        "book_recovery_rest_poll_error_max_secs": 61,
        "book_recovery_commit_timeout_secs": 13,
    }
    config = PolymarketDataClientConfig(**overrides)

    encoded = config.json()
    primitives = config.json_primitives()
    decoded = PolymarketDataClientConfig.parse(encoded)

    assert {field: getattr(decoded, field) for field in overrides} == overrides
    assert primitives["book_recovery_reconnect_backoff_secs"] == [1, 3, 7]
    assert all(
        primitives[field] == value
        for field, value in overrides.items()
        if field != "book_recovery_reconnect_backoff_secs"
    )
