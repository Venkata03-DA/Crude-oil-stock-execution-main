import os
import sys
from pathlib import Path

os.environ["DATABASE_URL"] = "sqlite+pysqlite:///:memory:"
os.environ["UI_LOGIN_PASSWORD"] = "test-password"
os.environ["UI_AUTH_SECRET"] = "test-secret"

root_dir = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root_dir / "services"))
sys.path.insert(0, str(root_dir / "services" / "api"))

for module_name in list(sys.modules):
    if module_name == "app" or module_name.startswith("app."):
        del sys.modules[module_name]

from services.api.app import main


def test_ui_token_round_trip():
    token_data = main._issue_ui_token()
    token = token_data["token"]
    assert main._verify_ui_token(token) is True
    assert main._verify_ui_token(f"{token}x") is False
