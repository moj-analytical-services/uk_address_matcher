from __future__ import annotations

import base64
import hashlib
import re
from pathlib import Path
from unittest.mock import patch

from uk_address_matcher.labelling.generator import generate_labelling_html, main


def test_generated_html_contains_runtime_but_no_user_data(tmp_path: Path) -> None:
    output = generate_labelling_html(tmp_path / "review.html", open_browser=False)

    html = output.read_text(encoding="utf-8")

    assert "window.__UKAM_LABELLING_BOOTSTRAP__" not in html
    assert 'id="bundle-directory"' in html
    assert 'id="canonical-directory"' in html
    assert html.count("data:application/wasm;base64,") == 1
    assert html.count("data:text/javascript;base64,") == 1


def test_cli_generates_requested_output_path(tmp_path: Path) -> None:
    output = tmp_path / "cli-review.html"

    with patch(
        "sys.argv",
        ["ukam-labelling", "--output", str(output), "--no-browser"],
    ):
        assert main() == 0

    assert output.is_file()


def test_generated_html_allows_only_the_embedded_app_scripts(tmp_path: Path) -> None:
    html = generate_labelling_html(
        tmp_path / "review.html", open_browser=False
    ).read_text(encoding="utf-8")
    policy = re.search(r'http-equiv="Content-Security-Policy" content="([^"]+)"', html)
    assert policy is not None
    script = re.search(r'<script type="module">(.*?)</script>', html, re.DOTALL)
    assert script is not None
    digest = base64.b64encode(hashlib.sha256(script[1].encode()).digest()).decode()
    assert f"script-src 'sha256-{digest}' 'wasm-unsafe-eval'" in policy[1]
    connect = next(
        rule for rule in policy[1].split("; ") if rule.startswith("connect-src ")
    )
    assert connect.split()[1:] == [
        "data:",
        "https://extensions.duckdb.org/v1.4.3/wasm_mvp/parquet.duckdb_extension.wasm",
        "https://extensions.duckdb.org/v1.4.3/wasm_mvp/json.duckdb_extension.wasm",
    ]
    assert 'href="data:image/png;base64,' in html
