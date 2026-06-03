# Diseño: Ingesta de OHLCV histórico de equities desde TradingView

> Estado: **Propuesta de diseño** (sin implementación todavía)
> Alcance: datos OHLCV históricos · mercado de **acciones/equities** · `ag-quant-lab`

## 1. Objetivo

Poder consumir velas históricas (OHLCV) de **muchos símbolos de acciones** y
múltiples timeframes para alimentar análisis cuantitativo (backtesting,
features, research), usando TradingView como fuente de datos.

"Muchos pares e información" se traduce aquí en:

- N símbolos de equities (ej. S&P 500, Nasdaq 100, watchlists propias).
- Varios timeframes por símbolo (ej. 1D, 1h, 15m).
- Histórico profundo cuando esté disponible.

## 2. Realidad de la fuente: TradingView no tiene API oficial de datos

Esto condiciona todo el diseño y hay que tenerlo claro antes de escribir código.

- **No existe** una REST API pública/documentada de TradingView para descargar
  precios históricos.
- La vía técnica para OHLCV es el **websocket interno** que usa el navegador,
  expuesto por librerías **no oficiales** (principalmente `tvdatafeed`).
- Implicaciones:
  - **Fragilidad**: si TradingView cambia su protocolo, la ingesta se rompe.
  - **Términos de Servicio**: el scraping del websocket va contra los ToS de
    TradingView. Aceptable para **research personal**; **no** apto para uso
    comercial o redistribución de datos.
  - **Rate limits / bans**: peticiones agresivas pueden provocar bloqueos de IP
    o de cuenta. Hay que ir con cuidado (throttling, reintentos suaves).

### Recomendación de proveniencia

Para un quant lab, lo más sano es **abstraer la fuente** detrás de una interfaz
común (`DataProvider`) de modo que TradingView sea *un* proveedor intercambiable.
Así, si conviene, se puede sustituir o complementar por fuentes con licencia
clara para equities sin reescribir el resto del sistema:

| Proveedor   | Tipo            | Coste     | Legalidad equities | Notas |
|-------------|-----------------|-----------|--------------------|-------|
| TradingView | No oficial (ws) | Gratis    | Zona gris (ToS)    | Esta propuesta |
| yfinance    | No oficial      | Gratis    | Zona gris          | Yahoo Finance |
| Alpha Vantage | API oficial   | Free/pago | OK                 | Rate limits bajos en free |
| Twelve Data | API oficial     | Free/pago | OK                 | Buen free tier |
| Polygon.io  | API oficial     | Pago      | OK                 | Calidad alta |
| Alpaca      | API oficial     | Free/pago | OK                 | Incluye trading |

El diseño abajo mantiene TradingView como implementación inicial pero deja la
puerta abierta a estos.

## 3. Dependencia técnica principal

- **`tvDatafeed`** (paquete `tvdatafeed`, fork mantenido en
  `rongardF/tvdatafeed`). Expone:
  - `TvDatafeed(username, password)` — login opcional; sin login da histórico
    más limitado.
  - `get_hist(symbol, exchange, interval, n_bars, extended_session)` —
    devuelve un `pandas.DataFrame` con columnas `symbol, open, high, low,
    close, volume` indexado por datetime.
  - `Interval` enum (`in_1_minute`, `in_5_minute`, `in_1_hour`, `in_daily`,
    `in_weekly`, ...).
  - `search_symbol(text, exchange)` — resolver tickers.

Para equities, cada símbolo necesita su **exchange** de TradingView
(ej. `AAPL`/`NASDAQ`, `JPM`/`NYSE`). El mapeo símbolo→exchange es una pieza
de datos que hay que mantener.

## 4. Arquitectura propuesta

```
ag-quant-lab/
├── src/agquant/
│   ├── providers/
│   │   ├── base.py            # interfaz DataProvider (ABC)
│   │   └── tradingview.py     # TradingViewProvider (envuelve tvdatafeed)
│   ├── ingest/
│   │   ├── universe.py        # carga del universo de símbolos + exchange
│   │   ├── scheduler.py       # orquesta descargas (batch, throttle, retry)
│   │   └── runner.py          # CLI de ingesta
│   ├── storage/
│   │   ├── parquet_store.py   # particionado symbol/timeframe -> parquet
│   │   └── catalog.py         # metadatos: último bar, gaps, integridad
│   └── config.py              # settings (timeframes, paths, credenciales)
├── data/                      # (gitignored) parquet local
│   └── ohlcv/{interval}/{symbol}.parquet
├── universe/
│   └── equities.csv           # symbol, exchange, nombre, activo?
└── docs/design/tradingview-ohlcv-equities.md
```

### 4.1 Interfaz `DataProvider` (contrato)

```python
class DataProvider(ABC):
    @abstractmethod
    def get_ohlcv(
        self,
        symbol: str,
        exchange: str,
        interval: Interval,
        n_bars: int,
    ) -> pd.DataFrame:  # index=datetime, cols=[open,high,low,close,volume]
        ...
```

`TradingViewProvider` implementa esto envolviendo `tvdatafeed` y normalizando
el DataFrame de salida (tz, nombres de columnas, dtypes).

### 4.2 Universo de símbolos (`universe/equities.csv`)

Fuente de verdad de "muchos pares". Columnas mínimas:

```
symbol,exchange,name,active
AAPL,NASDAQ,Apple Inc.,1
MSFT,NASDAQ,Microsoft Corp.,1
JPM,NYSE,JPMorgan Chase,1
```

Se puede seedear desde una lista índice (S&P 500 / Nasdaq 100). El campo
`exchange` es obligatorio para TradingView.

### 4.3 Scheduler / ingesta por lotes

Responsable de "muchos pares" de forma segura:

- Itera el universo × timeframes configurados.
- **Throttling**: pausa configurable entre peticiones (p. ej. 0.5–2 s) para no
  disparar bans.
- **Reintentos** con backoff exponencial ante fallos de websocket.
- **Modo incremental**: consulta el catálogo para saber el último bar y pedir
  solo lo nuevo (`n_bars` ajustado), evitando descargas completas repetidas.
- **Resiliencia**: errores por símbolo no abortan el lote; se registran y se
  continúa. Reporte final de éxitos/fallos.

### 4.4 Almacenamiento (Parquet + catálogo)

- Un archivo Parquet por `{interval}/{symbol}` (columnar, rápido, comprime bien).
- `catalog.py` mantiene metadatos: primer/último bar, nº de filas, detección de
  gaps, timestamp de la última actualización.
- `data/` va en `.gitignore` (los datos no se commitean).

## 5. Flujo de uso (previsto)

```bash
# 1. Definir universo
#    editar universe/equities.csv

# 2. Ingesta completa inicial
python -m agquant.ingest.runner --interval 1d --bars 5000

# 3. Actualización incremental (cron/scheduler)
python -m agquant.ingest.runner --interval 1d --incremental
```

Y desde research:

```python
from agquant.storage.parquet_store import load_ohlcv
df = load_ohlcv("AAPL", interval="1d")
```

## 6. Riesgos y mitigaciones

| Riesgo | Impacto | Mitigación |
|--------|---------|------------|
| Cambio de protocolo TV | Ingesta rota | Interfaz `DataProvider` permite cambiar de fuente; tests de humo |
| Ban por rate limit | Sin datos temporal | Throttle + backoff + ingesta incremental |
| ToS / uso comercial | Legal | Limitar a research personal; documentar; preparar fuente con licencia |
| Calidad/gaps de datos | Sesgo en research | Catálogo con detección de gaps + validaciones |
| Mapeo símbolo↔exchange | Símbolos no resueltos | `search_symbol` + universo curado |

## 7. Decisiones abiertas (para confirmar antes de implementar)

1. **Login de TradingView**: ¿usar cuenta (más histórico) o anónimo? Si cuenta,
   ¿de dónde salen las credenciales? (env vars / secret manager).
2. **Timeframes objetivo**: ¿solo diario al principio, o también intradía?
3. **Tamaño del universo inicial**: ¿S&P 500 completo o un subconjunto de prueba?
4. **¿Mantener TradingView como única fuente** o ya prever un segundo proveedor
   oficial (Twelve Data / Alpha Vantage) en paralelo desde el día 1?

## 8. Próximo paso

Si se aprueba este diseño, el primer incremento de implementación (MVP) sería:

1. `providers/base.py` + `providers/tradingview.py` con `get_ohlcv`.
2. `universe/equities.csv` con ~10 símbolos de prueba.
3. `storage/parquet_store.py` (escritura/lectura).
4. `ingest/runner.py` mínimo (sin scheduler avanzado).

Esto valida la fuente end-to-end con pocos símbolos antes de escalar a "muchos".
