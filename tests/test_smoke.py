import pyxoms
from pyxoms import XomsError, __version__, core_version, order_routing_enabled


def test_stage0_smoke() -> None:
    assert __version__ == "0.1.2"
    assert core_version() == "0.1.2"
    assert order_routing_enabled() is False


def test_public_exports_and_exception_hierarchy() -> None:
    assert "_testing" not in pyxoms.__all__
    for name in pyxoms.__all__:
        assert hasattr(pyxoms, name)

    for exc_cls in (
        pyxoms.ConfigError,
        pyxoms.ProtocolError,
        pyxoms.AuthError,
        pyxoms.RestError,
        pyxoms.WsError,
    ):
        assert issubclass(exc_cls, XomsError)
