# xoms-rs

Cliente open source no oficial de datos de mercado (*Market Data*) compatible con endpoints de Primary API / xOMS, construido con un núcleo puro en Rust (`xoms-core`) y bindings ABI3 para Python (`pyxoms`).

> **Importante — Aviso Legal y de No Afiliación**: `xoms-rs` y `pyxoms` son proyectos independientes de código abierto **sin afiliación, respaldo ni patrocinio** de Primary S.A., A3 Mercados (Matba Rofex) ni BYMA.
>
> - **Solo Market Data**: El envío y ruteo de órdenes está omitido intencionalmente hasta que un ADR explícito lo habilite.
> - **Credenciales propias**: Cada usuario es responsable de cumplir con los términos de su broker/ALyC, las licencias de datos de los mercados y los requisitos de homologación de Primary.
> - **Sin datos reales de mercado**: Está estrictamente prohibido incluir o pegar cotizaciones reales, catálogos, tokens o números de cuenta en el repositorio.

## Instalación

```bash
pip install pyxoms
# o con uv
uv add pyxoms
```

## Características principales

- **Núcleo seguro en Rust + `rustls` puro**: `#![forbid(unsafe_code)]` en `xoms-core`, REST solo HTTPS (sin redirecciones), WebSockets solo `wss://` y `openssl-sys` prohibido vía `cargo-deny`.
- **Bindings Python ABI3 (`>=3.12`) liberando el GIL**: Actor WebSocket en Tokio en segundo plano, un solo wheel compatible con Python 3.12–3.14 y objetos inmutables en Python.
- **Precisión financiera**: `rust_decimal::Decimal` / `decimal.Decimal` exactos para precios, tamaños y volúmenes (nunca `f64`), más fechas/timestamps en UTC.
- **Correctitud de estructura de mercado**: Mantiene separados los plazos BYMA (`CI`, `24hs`, `48hs`) en `BymaSettlementQuotes`, soporta sufijos `BymaOther` (`72hs`, `T0`, `T1`, `T2`, `CN`, `PL`), modela curvas de cauciones `PESOS` / `DOLAR` / `CABLE` (`1..=365` días) y respeta el orden estricto `smd` (`type` primero y `symbol` antes que `marketId`).
- **Motor WebSocket Sans-I/O resiliente**: Backoff exponencial con jitter sin `f64`, renovación monotónica de `/auth/getToken` cada 50 minutos, heartbeats/idle timeout, `Conflator` con merge por campo y aislamiento ante *batch poisoning*.
- **Dos modos de entrega**: Entrega conflacionada del último estado por defecto, o un journal opcional acotado, sin pérdida y ordenado, que falla de inmediato con un error tipado en vez de descartar updates.

## Ejemplo rápido (Python `asyncio`)

```python
import asyncio
from pyxoms import DeliveryMode, InstrumentCatalog, MarketDataClient, MarketDataEntry, XomsConfig


async def main() -> None:
    # Lee XOMS_ENV (REMARKET | LIVE | LIVE:<BROKER>), XOMS_API_URL, XOMS_WS_URL, XOMS_USER, XOMS_PASSWORD
    cfg = XomsConfig.from_env()
    client = MarketDataClient(cfg)

    # Descarga y serializa el catálogo sin reconstruir dicts en Python
    catalog = await client.fetch_catalog()
    cached_json = catalog.to_json()
    reloaded = InstrumentCatalog.parse_json(cached_json)
    print(f"Instrumentos cargados: {len(reloaded)}")

    # Stream WebSocket conflacionado (símbolos sintéticos de ejemplo)
    async with client.stream(["MERV - XMEV - SYNA - 24hs", "MERV - XMEV - PESOS - 1D"]) as stream:
        dirty = await stream.wait_dirty(timeout_ms=2_000)
        for quote in dirty:
            bid = quote.best_bid.price if quote.best_bid else None
            print(quote.instrument.symbol, bid)

        byma = stream.byma_settlements("SYNA")
        pesos_curve = stream.caucion_curve("PESOS")
        print(byma.t24h, pesos_curve.shortest())

    # Entrega journal: cada update en orden de llegada, con límite y fallo explícito
    async with client.stream(["SYNA"], delivery=DeliveryMode.journal(50_000)) as stream:
        async for batch in stream.journal(max_entries=1_024):
            for entry in batch:
                if isinstance(entry, MarketDataEntry):
                    print(entry.sequence, entry.delta.last, entry.state.best_bid)
                else:  # SessionBoundary: "connected" / "disconnected"
                    print("session", entry.kind, entry.at)


asyncio.run(main())
```

## Inicio rápido

Requisitos previos: Rust stable (`rustfmt`, `clippy`), `cargo-deny` y `uv` (Python >= 3.12).

```bash
# 1. Verificar el workspace de Rust
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo deny check

# 2. Compilar la extensión de Python (con feature testing offline) y ejecutar validaciones
uv sync --group dev --no-install-project
uv run --no-sync maturin develop --features testing
uv run --no-sync ruff check . && uv run --no-sync ruff format --check .
uv run --no-sync mypy
uv run --no-sync pytest -q
uv run --no-sync python examples/adapter_pattern.py

# 3. Ejecutar benchmarks sintéticos offline
cargo bench -p xoms-core --bench market_data_bench -- --warm-up-time 0.2 --measurement-time 0.5
uv run --no-sync python benchmarks/bench_pyxoms.py
uv run --no-sync python benchmarks/compare_pure_python.py

# 4. Replicar CI localmente (Rust + Python 3.12 y 3.14 sobre HEAD)
./scripts/ci-local.sh

# 5. Smoke test manual opt-in contra reMarkets (fuera de CI; requiere .env local con XOMS_ENV=REMARKET)
cargo test -p xoms-core --test remarkets_smoke -- --ignored --nocapture
uv run python examples/remarkets_smoke.py

# 6. Fuzzing guiado por cobertura opcional (requiere Rust nightly + llvm-tools-preview + cargo-fuzz)
FUZZ_SECONDS=15 ./scripts/fuzz-smoke.sh
```

### Compilar e instalar una wheel

```bash
uv sync --group dev
uv run maturin build --release --out dist
uv pip install dist/pyxoms-*.whl
```

## Referencia de benchmarks sintéticos

Medido offline con `uv run python benchmarks/compare_pure_python.py` en Linux x86_64 (CPython 3.14, wheel `--release` ABI3) frente a una línea base equivalente en Python puro (`json` de stdlib + `Decimal`):

| Carga de trabajo (100% sintética) | Python puro (`json` + `Decimal`) | `pyxoms` (Rust ABI3) | Mejora |
|---|---:|---:|---:|
| Parseo de catálogo (1.600 instrumentos ×10) | `7.20 ms` mediana | **`2.72 ms`** mediana | **`2.6x` más rápido** |
| Parseo + conflación en lote (20k msgs) | `114,991 msg/s` | **`489,031 msg/s`** | **`4.3x` throughput** |
| Ráfaga async y jitter del loop (10k frames) | `112,874 msg/s` (`p99` `196.3 µs`) | **`372,305 msg/s`** (`p99` `2.1 µs`) | **`3.3x` (`max_stall` `0.21 ms` → `0.04 ms`)** |
| Pico de heap Python (`tracemalloc`, 10k frames) | `79.0 KiB` | **`24.7 KiB`** | **`3.2x` menos presión GC** |

## Arquitectura

| Componente | Responsabilidad | Tecnología |
|---|---|---|
| `crates/xoms-core` | Tipos de dominio, guardas de entorno, protocolo y transporte en Rust puro | Rust (`#![forbid(unsafe_code)]`) |
| `crates/pyxoms` | Capa FFI delgada en PyO3 ABI3 (`>=3.12`) liberando el GIL | Rust (`pyo3`) + `maturin` |
| `python/pyxoms` | Paquete Python tipado con stubs PEP 561 (`.pyi`) | Python >= 3.12 |

Consultar [ADR 0001](docs/adr/0001-mvp-scope-and-stack.md) para el detalle técnico de las decisiones de diseño.

### Perfiles de entorno y alcance de streaming

- **Perfiles `Environment` (*fail-closed*)**: `XomsConfig` / `XOMS_ENV` solo acepta `"REMARKET"`, `"LIVE"` o `"LIVE:<BROKER>"` (por ejemplo `"LIVE:ECO"`). Nombres sin prefijo como `"ECO"` se rechazan para evitar envíos accidentales a entornos productivos por un error de tipeo.
- **Modos de entrega**: `MarketDataStream` combina cada delta parcial `Md` en el estado por instrumento en ambos modos; solo cambia la entrega.

  | Modo | Para qué | Lectura | Si Python se atrasa |
  |---|---|---|---|
  | `DeliveryMode.conflated()` (por defecto) | Watchlists, UI, cotización: solo importa el último estado | `wait_dirty`, `drain_dirty`, `async for batch in stream` | Los updates intermedios se combinan; no hay error |
  | `DeliveryMode.journal(capacity)` | Grabación, backtests, estrategias tick a tick: importa cada update | `wait_journal`, `drain_journal`, `async for batch in stream.journal()` | Falla de inmediato con `JournalOverflowError` y cierra el stream; ningún update se descarta en silencio |

  Los lotes del journal contienen entradas `MarketDataEntry` (`sequence`, `received_at`, `delta` crudo, `state` combinado) y `SessionBoundary` (`"connected"` / `"disconnected"`). Las secuencias empiezan en `1` y son contiguas; los updates publicados mientras el socket está caído no se pueden recuperar, por eso los bordes de sesión marcan cada discontinuidad. En `MarketDataDelta`, `bids` / `offers` valen `None` cuando el frame omitió ese lado y `()` cuando lo vació.

  **Cómo dimensionar `capacity`**: cuenta entradas pendientes, y cada entrada guarda el delta más una copia del estado combinado. Dimensiónala para la peor ráfaga entre dos lecturas, no para la tasa promedio: una ráfaga sintética puede llenar el journal antes de que Python lea una sola vez. Monitorea `journal_len` y `journal_high_watermark` en producción. Las entradas aceptadas antes del overflow se siguen entregando en orden; la lectura siguiente lanza `JournalOverflowError` (`capacity`, `last_accepted_sequence`, `product`). Cada modo lanza `ConfigError` en los métodos de lectura del otro. Ver [ADR 0003](https://github.com/enzodrovandi/xoms-rs/blob/main/docs/adr/0003-journal-delivery-mode.md).

## Hoja de ruta

- **Etapa 0 (Completada)**: Base OSS, doble licencia, `cargo-deny`, CI local/remota, esqueleto del workspace y capa AI-friendly.
- **Etapa 1 (Completada)**: Dominio y protocolo (`config` con guardas, secretos redactados, `Clock`, `BymaSettlementQuotes`, orden estricto `smd`, parser dual `Md` con `rust_decimal` y `jiff::Timestamp`, y parser de errores `status: ERROR`).
- **Etapa 2 (Completada)**: Cliente REST asíncrono (`auth` `/auth/getToken` con TTL monotónico de 50m, `ReqwestTransport` sobre `rustls`, `InstrumentCatalog` y `RestClient` con refresh ante `401` y reintentos acotados).
- **Etapa 3 (Completada)**: Motor WebSocket Sans-I/O (`WsEngine` / `WsClient`), `WsTransport` + `TungsteniteTransport` (`rustls`) / `FakeWsTransport`, reconexión exponencial con jitter sin `f64`, módulo de cauciones (`caucion`), `Conflator` con estado por campo y aislamiento ante *batch poisoning*.
- **Etapa 4 y `v0.1.3` (Completada)**: API completa en `pyxoms` ABI3 (`MarketDataClient`, `MarketDataStream` con actor Tokio en segundo plano, tipos inmutables con `Decimal`/`UTC`, puente `asyncio` perezoso seguro ante cancelación), benchmarks en Rust (`criterion`) y Python, cauciones `CABLE`, sufijos `BymaOther`, `WsConfig.subscription_entries` configurable, `InstrumentCatalog.to_json()` sin pérdida, conflación en una sola pasada, `WsClient` cancel-safe, atributos estructurados en excepciones Python y empaquetado ABI3 listo para PyPI.
- **Etapa 5 y `v0.2.0` (Actual)**: Entrega journal opcional (`DeliveryMode.journal`, `JournalOverflowError`, bordes de sesión) junto a la entrega conflacionada, con tests de propiedades, simulación y FFI de la Etapa 5 ([ADR 0003](https://github.com/enzodrovandi/xoms-rs/blob/main/docs/adr/0003-journal-delivery-mode.md)).

## Integración asistida por IA

- [llms.txt](llms.txt): resumen estructurado del contrato público e invariantes.
- [skills/xoms-integration/SKILL.md](skills/xoms-integration/SKILL.md): skill exportable para otros repositorios.
- [examples/adapter_pattern.py](examples/adapter_pattern.py): patrón adaptador para desacoplar la aplicación consumidora.

## Licencia

Doble licencia **MIT OR Apache-2.0** ([LICENSE-MIT](LICENSE-MIT), [LICENSE-APACHE](LICENSE-APACHE)).

*English documentation: [README.md](README.md).*
