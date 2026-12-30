"""Hold a symbol to the asset class it was asked for.

FMP answers every class from one price endpoint, by symbol alone: asked for the
commodity "CL" it sends Colgate-Palmolive, and for the crypto "BTC" a fund. So
the class is settled here, before FMP is asked: a symbol is read as an
instrument of its class, or refused.
"""

from __future__ import annotations

from market_protocol import InstrumentRef, market_of, to_canonical
from market_protocol.enums import AssetClass

#: FMP's commodity codes (its ``commodities-list``) and the plain names that mean
#: only that contract. The code less its currency is the exchange's root (CL).
#: "Oil", "crude", "gas" and "wheat" each name more than one, so none is here.
COMMODITIES: dict[str, tuple[str, ...]] = {
    "CLUSD": ("WTI", "WTI crude", "WTI crude oil"),
    "BZUSD": ("Brent", "Brent crude", "Brent crude oil"),
    "NGUSD": ("natural gas", "natgas", "Henry Hub"),
    "RBUSD": ("gasoline", "RBOB"),
    "HOUSD": ("heating oil",),
    "GCUSD": ("gold",),
    "MGCUSD": ("micro gold",),
    "SIUSD": ("silver",),
    "SILUSD": ("micro silver",),
    "HGUSD": ("copper",),
    "ALIUSD": ("aluminum", "aluminium"),
    "PLUSD": ("platinum",),
    "PAUSD": ("palladium",),
    "ZCUSX": ("corn",),
    "ZSUSX": ("soybean", "soybeans"),
    "ZMUSD": ("soybean meal",),
    "ZLUSX": ("soybean oil",),
    "KEUSX": (),
    "ZOUSX": ("oats",),
    "ZRUSD": ("rough rice",),
    "KCUSX": ("coffee",),
    "SBUSX": ("sugar",),
    "CCUSD": ("cocoa",),
    "CTUSX": ("cotton",),
    "OJUSX": ("orange juice",),
    "LBUSD": ("lumber",),
    "DCUSD": ("milk",),
    "LEUSX": ("live cattle",),
    "GFUSX": ("feeder cattle",),
    "HEUSX": ("lean hogs",),
    "ESUSD": (),
    "NQUSD": (),
    "YMUSD": (),
    "RTYUSD": (),
    "ZBUSD": (),
    "ZNUSD": (),
    "ZFUSD": (),
    "ZTUSD": (),
    "ZQUSD": (),
    "DXUSD": (),
}

#: Withdrawn currency codes FMP still keeps rates under; the protocol lists active ones only.
_WITHDRAWN = frozenset({"CYP", "HRK", "LTL", "MXV", "SLL", "ZAC"})

#: FMP's coins that the protocol reads as something else: a ticker that is also a
#: currency code (MNTUSD is Mantle, not the tugrik), or a run it does not split.
_COINS = frozenset({
    "ERNUSD", "MNTUSD", "SBDUSD", "TOPUSD",
    "BTC.BUSD", "GUSD", "MUSD", "TUSD", "USDJ", "WUSD", "XUSD",
})


class AssetClassError(ValueError):
    """A symbol that names nothing in the class asked for.

    ``status_code`` marks the message as safe to show, so ``error_from_exception``
    hands it to the agent as ``invalid_argument``, as it does an FMP 4xx.
    """

    status_code = 422


def _run(symbol: str) -> str:
    return "".join(ch for ch in symbol.upper() if ch not in " -_/")


def _spellings() -> dict[str, str]:
    known: dict[str, str] = {}
    for code, names in COMMODITIES.items():
        root = code[:-3]
        for spelling in (code, root, f"{root}=F", *names):
            known[_run(spelling)] = code
    return known


_SPELLINGS = _spellings()
#: The spellings no other class shares: a code or a future, never a bare root or a name.
_CODES = {s: code for s, code in _SPELLINGS.items() if s == code or s.endswith("=F")}


def commodity_code(symbol: str) -> str | None:
    """FMP's code for a commodity spelled as its code, root (``CL``, ``CL=F``) or plain name."""
    run = _run(symbol).removesuffix(".GLBX")
    return _SPELLINGS.get(run) or _SPELLINGS.get(run.removesuffix("FUTURES"))


_PAIRS = frozenset({AssetClass.CRYPTO, AssetClass.FX})


def _read(symbol: str, hint: AssetClass | None = None) -> InstrumentRef | None:
    """The instrument the tools fetch for *symbol*, which the protocol strips of case, ``.US``, ``=X`` and the like."""
    try:
        return to_canonical(symbol, asset_class=hint)
    except ValueError:
        return None


def _is_currency(leg: str) -> bool:
    return leg in _WITHDRAWN or to_canonical(f"{leg}-USD").asset_class is AssetClass.FX


def pair_class(symbol: str, hint: AssetClass | None = None) -> str | None:
    """``crypto`` or ``forex`` when *symbol* spells a pair, else None.

    *hint* only splits a run (``PAXGUSD``) into legs. The legs decide the class,
    since a hinted read files anything under the class it is given.
    """
    ref = _read(symbol, hint)
    paired = ref is not None and ref.asset_class in _PAIRS
    if _run(symbol) in _COINS or (paired and _run(ref.symbol) in _COINS):
        return "crypto"
    if not paired:
        return None
    pair = ref.symbol
    base, dash, quote = pair.partition("-")
    if not dash:
        return None
    try:
        if _is_currency(base) and _is_currency(quote):
            return "forex"
        return "crypto" if to_canonical(pair).asset_class is AssetClass.CRYPTO else None
    except ValueError:
        return None


def _other_class(symbol: str) -> str:
    """Where to ask for *symbol* instead, when another class has it."""
    if code := _CODES.get(_run(symbol).removesuffix(".GLBX")):
        return f' {code} is a commodity: pass asset_class="commodity".'
    # Unhinted, only a known coin or two currencies read as a pair, so a guessed
    # commodity code (ZWUSD) is not sent on as a coin.
    kind = pair_class(symbol)
    if kind is None and pair_class(symbol, AssetClass.FX) == "forex":
        kind = "forex"
    return f' It is a {kind} pair: pass asset_class="{kind}".' if kind else ""


def symbol_in_class(symbol: str, asset_class: str) -> str:
    """The spelling of *symbol* to fetch as *asset_class*, or :class:`AssetClassError`.

    A stock keeps its spelling, and an index one (``^GSPC``) passes: the tool has
    no index class to ask by, and labels the answer ``index``.
    """
    if asset_class == "commodity":
        if code := commodity_code(symbol):
            return code
        raise AssetClassError(
            f"{symbol!r} is not a commodity symbol.{_other_class(symbol)} Commodities include CLUSD (WTI crude), "
            "BZUSD (Brent), NGUSD (natural gas), GCUSD (gold), SIUSD (silver) and HGUSD (copper)."
        )
    if asset_class == "stock":
        if not symbol.strip():
            raise AssetClassError(f"{symbol!r} is not a stock.")
        ref = _read(symbol, AssetClass.EQUITY)
        if ref is not None and market_of(ref) == "futures":
            code = commodity_code(symbol)
            raise AssetClassError(f"{symbol!r} is not a stock." + (
                f' {code} is a commodity: pass asset_class="commodity".' if code else ""))
        # GCUSD.US and BTCUSD.XNYS are sent to FMP as the bare code and pair.
        name = ref.symbol if ref is not None and market_of(ref) == "us" else symbol
        other = _other_class(name) or _other_class(symbol)
        if other or pair_class(symbol, AssetClass.CRYPTO) or pair_class(name, AssetClass.CRYPTO):
            raise AssetClassError(
                f"{symbol!r} is not a stock." + (other or ' It is spelled as a crypto pair: pass asset_class="crypto".')
            )
        if ref is not None and ref.asset_class is AssetClass.FX:
            return symbol_in_class(symbol, "forex")
        # FMP has coins with a dash in the name (YF-DAIUSD); a share class has a one-letter leg.
        dashed = "-" in name and pair_class(name.replace("-", ""), AssetClass.CRYPTO)
        if dashed or (ref is not None and ref.asset_class is AssetClass.CRYPTO):
            return symbol_in_class(symbol, "crypto")
        return symbol

    crypto = asset_class == "crypto"
    hint = AssetClass.CRYPTO if crypto else AssetClass.FX
    ref = _read(symbol, hint)
    name = ref.symbol if ref is not None else symbol
    run = _run(symbol)
    if run not in _CODES and _run(name) not in _CODES:
        if pair_class(symbol, hint) == asset_class:
            return symbol
        # A coin alone (BTC) is its dollar pair.
        if crypto and pair_class(f"{run}USD") == "crypto":
            return f"{run}USD"
    wanted = "a crypto pair" if crypto else "a forex pair"
    how = ("Write the coin and its quote, such as BTCUSD." if crypto
           else "Write both currencies, such as EURUSD.")
    raise AssetClassError(f"{symbol!r} is not {wanted}.{_other_class(name) or _other_class(symbol) or ' ' + how}")


def price_places(symbol: str, asset_class: str) -> int:
    """Decimal places from FMP's price to dollars: 2 for a commodity it quotes in cents (``ZCUSX``)."""
    # By the code, not the suffix alone: a fund's ticker can end in USX too (DFUSX).
    code = symbol.upper()
    return 2 if asset_class == "commodity" and code in COMMODITIES and code.endswith("USX") else 0
