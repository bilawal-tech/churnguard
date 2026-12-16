import tomllib
from pathlib import Path

from ui import settings

CONFIG_PATH = Path(__file__).resolve().parents[1] / ".streamlit" / "config.toml"


def _relative_luminance(hex_color: str) -> float:
    channels = [int(hex_color[index : index + 2], 16) / 255 for index in (1, 3, 5)]
    linear = [
        channel / 12.92 if channel <= 0.04045 else ((channel + 0.055) / 1.055) ** 2.4
        for channel in channels
    ]
    return sum(
        weight * channel
        for weight, channel in zip((0.2126, 0.7152, 0.0722), linear)
    )


def test_light_and_dark_theme_config():
    config = tomllib.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    theme = config["theme"]
    required = {"primaryColor", "backgroundColor", "secondaryBackgroundColor"}

    assert "base" not in theme
    for mode in ("light", "dark"):
        assert required <= theme[mode].keys()

    assert theme["light"]["primaryColor"] == settings.VERMILLION
    assert theme["light"]["backgroundColor"] == settings.LIGHT_BACKGROUND
    assert theme["light"]["secondaryBackgroundColor"] == settings.LIGHT_SURFACE
    assert theme["light"]["textColor"] == settings.LIGHT_TEXT
    assert theme["light"]["borderColor"] == settings.LIGHT_BORDER
    assert theme["light"]["linkColor"] == settings.BOTTLE
    assert settings.LIGHT_SURFACE == settings.BONE
    assert theme["dark"]["primaryColor"] == settings.VERMILLION_BRIGHT
    assert theme["dark"]["backgroundColor"] == settings.DARK_BACKGROUND
    assert theme["dark"]["secondaryBackgroundColor"] == settings.DARK_SURFACE
    assert theme["dark"]["textColor"] == settings.DARK_TEXT
    assert theme["dark"]["borderColor"] == settings.DARK_BORDER
    assert theme["dark"]["linkColor"] == settings.BOTTLE

    light_sidebar = theme["light"]["sidebar"]
    assert light_sidebar["primaryColor"] == settings.VERMILLION
    assert light_sidebar["backgroundColor"] == settings.BOTTLE
    assert light_sidebar["secondaryBackgroundColor"] == settings.BOTTLE_DEEP
    assert light_sidebar["textColor"] == settings.BONE
    assert light_sidebar["linkColor"] == settings.BONE
    assert light_sidebar["borderColor"] == settings.LIGHT_SIDEBAR_BORDER
    dark_sidebar = theme["dark"]["sidebar"]
    assert dark_sidebar["primaryColor"] == settings.VERMILLION_BRIGHT
    assert dark_sidebar["backgroundColor"] == settings.DARK_SIDEBAR
    assert dark_sidebar["secondaryBackgroundColor"] == settings.DARK_SIDEBAR
    assert dark_sidebar["textColor"] == settings.DARK_TEXT
    assert dark_sidebar["linkColor"] == settings.BOTTLE
    assert dark_sidebar["borderColor"] == settings.DARK_BORDER

    assert settings.LIGHT_POPUP == "#FBF8F1"
    assert settings.DARK_POPUP == "#2A3830"

    assert _relative_luminance(settings.LIGHT_SURFACE) < _relative_luminance(
        settings.LIGHT_BACKGROUND
    )
    assert _relative_luminance(settings.LIGHT_SURFACE) < _relative_luminance(
        settings.LIGHT_POPUP
    )
    assert _relative_luminance(settings.DARK_BACKGROUND) < _relative_luminance(
        settings.DARK_SURFACE
    ) < _relative_luminance(settings.DARK_POPUP)
    assert _relative_luminance(theme["dark"]["backgroundColor"]) < _relative_luminance(
        theme["dark"]["secondaryBackgroundColor"]
    )
