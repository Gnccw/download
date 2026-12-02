"""预置币种清单：`--symbols @usdt_perp` 展开为该文件内容。

全部周期（1m 3m 5m 15m 30m 1h 2h 4h 6h 8h 12h 1d 3d 1w 1mo）下，119 个有数据的标的
Parquet 合计约 10.8 GiB。zip 转完 Parquet 即删，下载期间峰值约 4 GiB。

分批方案按归档体积贪心均衡：
  @batch1x3~@batch3x3  每批约 4.4 GiB Parquet（zip 即下即删，峰值约 4.5 GiB，5 GB 磁盘偏紧）
  @batch1~@batch4      每批约 2.7 GiB Parquet，共 4 批
"""

# USD-M 永续 USDT 交易对基础币种（按用户提供清单）
USDT_PERP_BASE = """
BTC ETH PEPE TRB APT WLD LUNA CFX OP SOL DOGE GALA LUNC BLUR LTC ORDI FIL BCH
CHZ YGG PEOPLE CORE ETC XRP MASK LPT USTC GMT ETHW UMA FLM SHIB CEL ARB BNT
BIGTIME PERP CRV SNX LINK ENS API3 GAS UNI APE COMP MEME WAVES GRT STORJ ZETA
INJ TURBO EOS SUI DYDX BSV GFT ZIL ACE BNB MKR STARL TIA BAND JUP AGIX ETHFI
RSR SUSHI KNC STX W ATOM AGLD MATIC RVN CSPR TON ID MANA REN MAGIC AIDOGE AR
FITFI TRX ONT PYTH FTM AAVE NEO SLP JST ICP STRK SAND ANT CVC AXS LRC AVAX
ALPHA GODS MINA FLOKI SATS NOT IOST DASH ZEN ORBS EGLD AEVO MSN LDO IMX OMG
WOO CRO 1INCH HBAR ALGO QTUM ADA FET CELO SPELL MEW
""".split()

# 全部 15 个周期
ALL_INTERVALS = [
    "1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h",
    "6h", "8h", "12h", "1d", "3d", "1w", "1mo",
]

# ---- 4 批，每批 Parquet ≈ 2.7 GiB ----
BATCHES_4 = {
    1: """
    ETH BNB ATOM GRT COMP ALGO ZIL ONT UNI SNX RVN GALA
    OMG DYDX PEOPLE MATIC CELO SPELL LDO FET FLOKI BLUR SATS AGLD
    PYTH GAS W BSV AGIX SLP
    """.split(),
    2: """
    BTC ETC SHIB SOL CHZ FIL AVAX MKR CRV 1INCH KNC QTUM
    EOS OP REN GMT WOO APE SUI ARB CVC MINA MEME ACE
    UMA ANT TURBO AEVO LUNA ORBS
    """.split(),
    3: """
    DOGE BCH RSR ADA TRX SAND DASH AAVE ZEN SUSHI EGLD AXS
    FLM ICP MASK LPT API3 INJ PEPE MAGIC ID PERP ORDI YGG
    USTC TON ETHFI ETHW ZETA
    """.split(),
    4: """
    XRP LINK LTC IOST NEO BAND HBAR LRC TRB ALPHA STORJ MANA
    FTM AR ENS WAVES IMX APT LUNC CFX STX WLD TIA BNT
    BIGTIME STRK JUP NOT MEW JST
    """.split(),
}

# ---- 3 批，每批 Parquet ≈ 4.4 GiB ----
BATCHES_3 = {
    1: """
    ETH BCH BNB ATOM ADA TRX BAND FIL DASH LRC MKR CRV
    ALPHA EGLD KNC MANA EOS OMG ICP REN MATIC WOO CELO INJ
    LUNC FET MAGIC ID MINA TIA ORDI AGLD PYTH USTC STRK W
    AEVO MEW AGIX
    """.split(),
    2: """
    BTC LINK LTC SHIB GRT NEO COMP ALGO AVAX AAVE TRB ZEN
    1INCH STORJ RVN GALA FTM OP PEOPLE ENS GMT API3 SPELL APE
    LDO SUI CFX FLOKI BLUR WLD YGG ACE UMA ANT JUP TURBO
    BSV ZETA LUNA SLP
    """.split(),
    3: """
    DOGE XRP ETC RSR IOST SOL CHZ SAND HBAR ZIL ONT UNI
    SUSHI SNX AXS QTUM FLM DYDX AR MASK LPT WAVES IMX APT
    PEPE ARB CVC STX PERP MEME SATS BNT BIGTIME TON GAS ETHFI
    NOT ETHW ORBS JST
    """.split(),
}

# 默认使用 3 批（zip 即下即删后，5 GB 磁盘可用）
BATCHES = BATCHES_3

# 预设名固定：@batch1~4 永远是 4 批方案，@batch1x3~3x3 永远是 3 批方案
PRESETS = {
    "usdt_perp": USDT_PERP_BASE,
    **{f"batch{idx}": syms for idx, syms in BATCHES_4.items()},
    **{f"batch{idx}x3": syms for idx, syms in BATCHES_3.items()},
}


def expand_symbols(raw: str) -> list[str]:
    """支持 `@preset`、逗号分隔、空格分隔三种写法。"""
    tokens: list[str] = []
    for chunk in raw.split(","):
        for token in chunk.split():
            if token.strip():
                tokens.append(token.strip())

    expanded: list[str] = []
    for token in tokens:
        if token.startswith("@"):
            preset = PRESETS.get(token[1:].lower())
            if preset is None:
                raise ValueError(
                    f"未知预置清单：{token}（可用：{', '.join('@'+k for k in PRESETS)}）"
                )
            expanded.extend(preset)
        else:
            expanded.append(token)

    seen: set[str] = set()
    result: list[str] = []
    for sym in expanded:
        upper = sym.upper()
        if upper not in seen:
            seen.add(upper)
            result.append(upper)
    return result
