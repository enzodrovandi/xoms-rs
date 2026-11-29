# xoms-rs

Cliente open source no oficial de datos de mercado (*Market Data*) compatible con endpoints de Primary API / xOMS, construido con un núcleo puro en Rust (`xoms-core`) y bindings ABI3 para Python (`pyxoms`).

> [!IMPORTANT]
> **Aviso Legal y de No Afiliación**: `xoms-rs` y `pyxoms` son proyectos independientes de código abierto **sin afiliación, respaldo ni patrocinio** de Primary S.A., A3 Mercados (Matba Rofex) ni BYMA.
>
> - **Solo Market Data (`0.1.x`)**: El envío y ruteo de órdenes está omitido intencionalmente en el MVP.
> - **Credenciales propias**: Cada usuario es responsable de cumplir con los términos de su broker/ALyC, las licencias de datos de los mercados y los requisitos de homologación de Primary.
> - **Sin datos reales de mercado**: Está estrictamente prohibido incluir o pegar cotizaciones reales, catálogos, tokens o números de cuenta en el repositorio.

## Inicio rápido

Requisitos previos: Rust stable (`rustfmt`, `clippy`), `cargo-deny` y `uv` (Python >= 3.12).

```bash
# 1. Verificar el workspace de Rust
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo deny check

# 2. Compilar la extensión de Python y ejecutar validaciones
uv sync --extra dev
uv run ruff check . && uv run ruff format --check .
uv run mypy
uv run pytest -q
uv run python examples/adapter_pattern.py

# 3. Ejecutar benchmarks sintéticos offline
cargo bench -p xoms-core --bench market_data_bench -- --warm-up-time 0.2 --measurement-time 0.5
uv run python benchmarks/bench_pyxoms.py
uv run python benchmarks/compare_pure_python.py

# 4. Replicar CI localmente (Rust + Python 3.12 y 3.14 sobre HEAD)
./scripts/ci-local.sh

# 5. Smoke test manual opt-in contra reMarkets (fuera de CI; requiere .env local con XOMS_ENV=REMARKET)
cargo test -p xoms-core --test remarkets_smoke -- --ignored --nocapture
uv run python examples/remarkets_smoke.py
```

## Arquitectura

| Componente | Responsabilidad | Tecnología |
|---|---|---|
| `crates/xoms-core` | Tipos de dominio, guardas de entorno, protocolo y transporte en Rust puro | Rust (`#![forbid(unsafe_code)]`) |
| `crates/pyxoms` | Capa FFI delgada en PyO3 ABI3 (`>=3.12`) liberando el GIL | Rust (`pyo3`) + `maturin` |
| `python/pyxoms` | Paquete Python tipado con stubs PEP 561 (`.pyi`) | Python >= 3.12 |

Consultar [ADR 0001](docs/adr/0001-mvp-scope-and-stack.md) para el detalle técnico de las decisiones de diseño.

### Perfiles de entorno y alcance de streaming

- **Perfiles `Environment` (*fail-closed*)**: `XomsConfig` / `XOMS_ENV` solo acepta `"REMARKET"`, `"LIVE"` o `"LIVE:<BROKER>"` (por ejemplo `"LIVE:ECO"`). Nombres sin prefijo como `"ECO"` se rechazan para evitar envíos accidentales a entornos productivos por un error de tipeo.
- **Stream conflacionado (`0.1.x`)**: `Conflator` y `MarketDataStream` conflacionan deltas por instrumento en Rust fuera del GIL para minimizar jitter y presión de heap; el streaming sin pérdida tick-a-tick (`MarketDataMessage`) está planificado para `v0.2.0`.

## Hoja de ruta (MVP)

- **Etapa 0 (Completada)**: Base OSS, doble licencia, `cargo-deny`, CI local/remota, esqueleto del workspace y capa AI-friendly.
- **Etapa 1 (Completada)**: Dominio y protocolo (`config` con guardas, secretos redactados, `Clock`, `BymaSettlementQuotes`, orden estricto `smd`, parser dual `Md` con `rust_decimal` y `jiff::Timestamp`, y parser de errores `status: ERROR`).
- **Etapa 2 (Completada)**: Cliente REST asíncrono (`auth` `/auth/getToken` con TTL monotónico de 50m, `ReqwestTransport` sobre `rustls`, `InstrumentCatalog` y `RestClient` con refresh ante `401` y reintentos acotados).
- **Etapa 3 (Completada)**: Motor WebSocket Sans-I/O (`WsEngine` / `WsClient`), `WsTransport` + `TungsteniteTransport` (`rustls`) / `FakeWsTransport`, reconexión exponencial con jitter sin `f64`, módulo de cauciones (`caucion`), `Conflator` con estado por campo y aislamiento ante *batch poisoning*.
- **Etapa 4 (Completada)**: API completa en `pyxoms` ABI3 (`MarketDataClient`, `MarketDataStream` con actor Tokio en segundo plano, tipos inmutables con `Decimal`/`UTC`, puente `asyncio` perezoso seguro ante cancelación) + benchmarks de latencia y throughput en Rust (`criterion`) y Python.

## Integración asistida por IA

- [llms.txt](llms.txt): resumen estructurado del contrato público e invariantes.
- [skills/xoms-integration/SKILL.md](skills/xoms-integration/SKILL.md): skill exportable para otros repositorios.
- [examples/adapter_pattern.py](examples/adapter_pattern.py): patrón adaptador para desacoplar la aplicación consumidora.

## Licencia

Doble licencia **MIT OR Apache-2.0** ([LICENSE-MIT](LICENSE-MIT), [LICENSE-APACHE](LICENSE-APACHE)).

*English documentation: [README.md](README.md).*
