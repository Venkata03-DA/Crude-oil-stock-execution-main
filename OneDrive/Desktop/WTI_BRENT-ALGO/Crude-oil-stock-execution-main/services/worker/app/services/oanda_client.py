import os
from datetime import datetime, timezone
from typing import Dict, List, Optional

import requests
from requests import RequestException, Response, Session

from shared.trading import get_logger

from app.monitoring import record_oanda_api_call


logger = get_logger("worker.oanda")

def _clean_env(name: str) -> str | None:
    raw = os.getenv(name)
    if raw is None:
        return None
    return raw.split("#", 1)[0].strip()


class OandaClient:
    def __init__(self) -> None:
        mode = (_clean_env("DATA_MODE") or "auto").lower()
        live_account_id = _clean_env("OANDA_LIVE_ACCOUNT_ID")
        live_token = _clean_env("OANDA_LIVE_API_TOKEN")
        live_base_url = _clean_env("OANDA_LIVE_BASE_URL") or "https://api-fxtrade.oanda.com"
        demo_account_id = _clean_env("OANDA_DEMO_ACCOUNT_ID")
        demo_token = _clean_env("OANDA_DEMO_API_TOKEN")
        demo_base_url = _clean_env("OANDA_DEMO_BASE_URL") or "https://api-fxpractice.oanda.com"

        if mode == "auto":
            mode = "live" if live_account_id and live_token else "demo"
        elif mode == "live" and not (live_account_id and live_token):
            mode = "demo"

        if mode == "live":
            self.base_url = live_base_url
            self.account_id = live_account_id or ""
            self.token = live_token or ""
        else:
            self.base_url = demo_base_url
            self.account_id = demo_account_id or ""
            self.token = demo_token or ""
        self.session = requests.Session()

    def _log_rate_limit(self, response: Response, path: str) -> None:
        remaining = response.headers.get("X-RateLimit-Remaining")
        reset = response.headers.get("X-RateLimit-Reset")
        if remaining or reset:
            logger.debug(
                "OANDA rate limit status.",
                extra={
                    "event_code": "OANDA_RATE_LIMIT",
                    "metadata": {
                        "path": path,
                        "remaining": remaining,
                        "reset": reset,
                    },
                },
            )

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict | None = None,
        json: dict | None = None,
        timeout: int = 10,
    ) -> Response:
        url = f"{self.base_url}{path}"
        started = datetime.now(timezone.utc)
        response = self.session.request(
            method,
            url,
            headers=self._headers(),
            params=params,
            json=json,
            timeout=timeout,
        )
        elapsed = (datetime.now(timezone.utc) - started).total_seconds()
        self._log_rate_limit(response, path)
        record_oanda_api_call(path, method.upper(), response.status_code, elapsed)
        response.raise_for_status()
        return response

    def _headers(self) -> dict:
        return {"Authorization": f"Bearer {self.token}"}

    def get_pricing(self, instruments: List[str]) -> Dict[str, float]:
        params = {"instruments": ",".join(instruments)}
        started = datetime.now(timezone.utc)
        response = self._request("get", f"/v3/accounts/{self.account_id}/pricing", params=params)
        elapsed = (datetime.now(timezone.utc) - started).total_seconds()
        logger.debug(
            "OANDA pricing request completed.",
            extra={
                "event_code": "OANDA_PRICING_LATENCY",
                "metadata": {"elapsed_seconds": round(elapsed, 3)},
            },
        )
        data = response.json()
        prices: Dict[str, float] = {}
        for item in data.get("prices", []):
            bids = item.get("bids", [])
            asks = item.get("asks", [])
            if not bids or not asks:
                continue
            bid = float(bids[0]["price"])
            ask = float(asks[0]["price"])
            prices[item["instrument"]] = round((bid + ask) / 2, 5)
        missing = [inst for inst in instruments if inst not in prices]
        if missing:
            raise RuntimeError(f"Missing pricing for {missing}")
        return prices

    def get_pricing_status(self, instruments: List[str]) -> Dict[str, dict]:
        url = f"{self.base_url}/v3/accounts/{self.account_id}/pricing"
        params = {"instruments": ",".join(instruments)}
        response = self._request("get", f"/v3/accounts/{self.account_id}/pricing", params=params)
        data = response.json()
        status_map: Dict[str, dict] = {}
        for item in data.get("prices", []):
            instrument = item.get("instrument")
            if not instrument:
                continue
            status_map[instrument] = {
                "status": item.get("status"),
                "tradeable": item.get("tradeable"),
                "time": item.get("time"),
            }
        return status_map

    def get_account_summary(self) -> dict:
        response = self._request("get", f"/v3/accounts/{self.account_id}/summary")
        return response.json().get("account", {})

    def get_positions(self) -> Dict[str, Dict[str, float]]:
        response = self._request("get", f"/v3/accounts/{self.account_id}/positions")
        data = response.json()
        positions: Dict[str, Dict[str, float]] = {}
        for item in data.get("positions", []):
            instrument = item.get("instrument")
            if not instrument:
                continue
            long_units = float(item.get("long", {}).get("units", "0"))
            short_units = float(item.get("short", {}).get("units", "0"))
            positions[instrument] = {
                "long": abs(long_units),
                "short": abs(short_units),
            }
        return positions

    def get_open_positions(self) -> List[dict]:
        response = self._request("get", f"/v3/accounts/{self.account_id}/openPositions")
        data = response.json()
        positions: List[dict] = []
        for item in data.get("positions", []):
            instrument = item.get("instrument")
            if not instrument:
                continue
            long = item.get("long", {})
            short = item.get("short", {})
            long_units = float(long.get("units", "0"))
            short_units = float(short.get("units", "0"))
            if long_units != 0:
                positions.append(
                    {
                        "instrument": instrument,
                        "side": "BUY",
                        "units": abs(int(long_units)),
                        "entry_price": float(long.get("averagePrice", 0.0)),
                    }
                )
            if short_units != 0:
                positions.append(
                    {
                        "instrument": instrument,
                        "side": "SELL",
                        "units": abs(int(short_units)),
                        "entry_price": float(short.get("averagePrice", 0.0)),
                    }
                )
        return positions

    def get_open_trades(self) -> List[dict]:
        response = self._request("get", f"/v3/accounts/{self.account_id}/openTrades")
        data = response.json()
        trades: List[dict] = []
        for item in data.get("trades", []):
            instrument = item.get("instrument")
            if not instrument:
                continue
            take_profit = item.get("takeProfitOrder") or {}
            take_profit_price = take_profit.get("price")
            take_profit_order_id = take_profit.get("id")
            unrealized_pl = item.get("unrealizedPL")
            units = float(item.get("currentUnits", "0"))
            if units == 0:
                continue
            trades.append(
                {
                    "instrument": instrument,
                    "side": "BUY" if units > 0 else "SELL",
                    "units": abs(int(units)),
                    "entry_price": float(item.get("price", 0.0)),
                    "trade_id": item.get("id"),
                    "take_profit_price": float(take_profit_price) if take_profit_price is not None else None,
                    "take_profit_order_id": str(take_profit_order_id) if take_profit_order_id is not None else None,
                    "unrealized_pl": float(unrealized_pl) if unrealized_pl is not None else None,
                }
            )
        return trades

    def get_pending_orders(self) -> List[dict]:
        response = self._request("get", f"/v3/accounts/{self.account_id}/pendingOrders")
        data = response.json()
        orders: List[dict] = []
        for item in data.get("orders", []):
            instrument = item.get("instrument")
            if not instrument:
                continue
            price = item.get("price")
            if price is None:
                price = item.get("priceBound")
            orders.append(
                {
                    "id": item.get("id"),
                    "instrument": instrument,
                    "type": item.get("type"),
                    "units": item.get("units"),
                    "price": price,
                    "state": item.get("state"),
                    "time_in_force": item.get("timeInForce"),
                    "created_at": item.get("createTime"),
                    "trade_id": item.get("tradeID") or item.get("tradeId"),
                }
            )
        return orders

    def get_order_fills_since(self, start_time: datetime, end_time: Optional[datetime] = None) -> List[dict]:
        if start_time.tzinfo is None:
            start_time = start_time.replace(tzinfo=timezone.utc)
        params = {
            "from": start_time.isoformat(timespec="seconds"),
            "type": "ORDER_FILL",
        }
        if end_time is not None:
            if end_time.tzinfo is None:
                end_time = end_time.replace(tzinfo=timezone.utc)
            params["to"] = end_time.isoformat(timespec="seconds")
        response = self._request("get", f"/v3/accounts/{self.account_id}/transactions", params=params)
        data = response.json()
        fills: List[dict] = []
        for item in data.get("transactions", []):
            if item.get("type") != "ORDER_FILL":
                continue
            trade_opened = item.get("tradeOpened") or {}
            if not trade_opened:
                continue
            fills.append(
                {
                    "id": item.get("id"),
                    "time": item.get("time"),
                    "instrument": item.get("instrument"),
                    "units": item.get("units"),
                    "price": item.get("price"),
                    "order_id": item.get("orderID"),
                    "trade_id": trade_opened.get("tradeID") or trade_opened.get("id"),
                }
            )
        return fills

    def get_transactions_since_id(self, since_id: int | str) -> List[dict]:
        transactions: List[dict] = []
        next_id = str(since_id)
        max_pages = 10
        for _ in range(max_pages):
            response = self._request(
                "get",
                f"/v3/accounts/{self.account_id}/transactions/sinceid",
                params={"id": next_id},
            )
            data = response.json()
            batch = data.get("transactions", [])
            transactions.extend(batch)
            last_tx_id = data.get("lastTransactionID")
            if not batch:
                break
            try:
                last_batch_id = int(batch[-1].get("id"))
            except (TypeError, ValueError):
                break
            if last_tx_id is None:
                break
            try:
                last_tx_id_int = int(last_tx_id)
            except (TypeError, ValueError):
                break
            if last_batch_id >= last_tx_id_int:
                break
            next_id = str(last_batch_id)
        return transactions

    def get_trade_closing_fills_since(
        self,
        start_time: datetime,
        end_time: Optional[datetime] = None,
    ) -> List[dict]:
        if start_time.tzinfo is None:
            start_time = start_time.replace(tzinfo=timezone.utc)
        params = {
            "from": start_time.isoformat(timespec="seconds"),
            "type": "ORDER_FILL",
        }
        if end_time is not None:
            if end_time.tzinfo is None:
                end_time = end_time.replace(tzinfo=timezone.utc)
            params["to"] = end_time.isoformat(timespec="seconds")
        response = self._request("get", f"/v3/accounts/{self.account_id}/transactions", params=params)
        data = response.json()
        closes: List[dict] = []
        for item in data.get("transactions", []):
            if item.get("type") != "ORDER_FILL":
                continue
            trade_closed = item.get("tradeClosed") or item.get("tradeReduced") or {}
            if not trade_closed:
                continue
            closes.append(
                {
                    "id": item.get("id"),
                    "time": item.get("time"),
                    "instrument": item.get("instrument"),
                    "units": item.get("units"),
                    "price": item.get("price"),
                    "order_id": item.get("orderID"),
                    "trade_id": trade_closed.get("tradeID") or trade_closed.get("id"),
                    "profit": item.get("pl") or item.get("realizedPL"),
                }
            )
        return closes

    def get_trade_closes_since(self, start_time: datetime, end_time: Optional[datetime] = None) -> List[dict]:
        if start_time.tzinfo is None:
            start_time = start_time.replace(tzinfo=timezone.utc)
        params = {
            "from": start_time.isoformat(timespec="seconds"),
            "type": "TRADE_CLOSE",
        }
        if end_time is not None:
            if end_time.tzinfo is None:
                end_time = end_time.replace(tzinfo=timezone.utc)
            params["to"] = end_time.isoformat(timespec="seconds")
        try:
            response = self._request("get", f"/v3/accounts/{self.account_id}/transactions", params=params)
        except RequestException as exc:
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if status == 400:
                params.pop("type", None)
                response = self._request("get", f"/v3/accounts/{self.account_id}/transactions", params=params)
            else:
                raise
        data = response.json()
        closes: List[dict] = []
        for item in data.get("transactions", []):
            if item.get("type") != "TRADE_CLOSE":
                continue
            closes.append(
                {
                    "id": item.get("id"),
                    "time": item.get("time"),
                    "instrument": item.get("instrument"),
                    "units": item.get("units"),
                    "price": item.get("price"),
                    "trade_id": item.get("tradeID"),
                    "order_id": item.get("orderID"),
                    "profit": item.get("realizedPL"),
                }
            )
        return closes

    def cancel_order(self, order_id: str) -> dict:
        response = self._request("put", f"/v3/accounts/{self.account_id}/orders/{order_id}/cancel")
        return response.json()

    def close_trade(self, trade_id: str) -> dict:
        response = self._request("put", f"/v3/accounts/{self.account_id}/trades/{trade_id}/close")
        return response.json()

    def get_tradeable(self, instruments: List[str]) -> Dict[str, bool]:
        url = f"{self.base_url}/v3/accounts/{self.account_id}/instruments"
        params = {"instruments": ",".join(instruments)}
        response = requests.get(url, headers=self._headers(), params=params, timeout=10)
        response.raise_for_status()
        data = response.json()
        tradeable: Dict[str, bool] = {}
        for item in data.get("instruments", []):
            name = item.get("name")
            if not name:
                continue
            tradeable[name] = str(item.get("tradeable", "false")).lower() == "true"
        for instrument in instruments:
            tradeable.setdefault(instrument, False)
        return tradeable

    def place_order(self, parsed: dict) -> dict:
        url = f"{self.base_url}/v3/accounts/{self.account_id}/orders"
        order_type = parsed.get("order_type", "MARKET").upper()
        price = parsed.get("price")
        reduce_only = bool(parsed.get("reduce_only"))
        take_profit = parsed.get("take_profit_price")
        payload = {"order": {"type": order_type}}
        if order_type == "TAKE_PROFIT":
            trade_id = parsed.get("trade_id")
            if not trade_id or price is None:
                raise ValueError("trade_id and price required for TAKE_PROFIT order")
            payload["order"]["tradeID"] = str(trade_id)
            payload["order"]["price"] = str(price)
            payload["order"]["timeInForce"] = "GTC"
        else:
            payload["order"].update(
                {
                    "instrument": parsed["instrument"],
                    "units": str(parsed["units"]),
                    "positionFill": "REDUCE_ONLY" if reduce_only else "DEFAULT",
                }
            )
        if take_profit is not None and not reduce_only:
            payload["order"]["takeProfitOnFill"] = {"price": str(take_profit)}
        if order_type == "MARKET":
            payload["order"]["timeInForce"] = "FOK"
        elif order_type != "TAKE_PROFIT":
            if price is None:
                raise ValueError("Price required for LIMIT/STOP order")
            payload["order"]["price"] = str(price)
            payload["order"]["timeInForce"] = "GTC"
        response = requests.post(url, headers=self._headers(), json=payload, timeout=10)
        response.raise_for_status()
        return response.json()

    def get_candles(self, instrument: str, granularity: str, count: int = 200) -> List[dict]:
        url = f"{self.base_url}/v3/instruments/{instrument}/candles"
        params = {"granularity": granularity, "count": count, "price": "M"}
        response = requests.get(url, headers=self._headers(), params=params, timeout=10)
        response.raise_for_status()
        data = response.json()
        candles: List[dict] = []
        for item in data.get("candles", []):
            mid = item.get("mid") or {}
            try:
                candles.append(
                    {
                        "time": item.get("time"),
                        "open": float(mid.get("o")),
                        "high": float(mid.get("h")),
                        "low": float(mid.get("l")),
                        "close": float(mid.get("c")),
                    }
                )
            except (TypeError, ValueError):
                continue
        return candles
