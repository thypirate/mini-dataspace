import json
import shutil

import httpx
import pytest

from demo import run_connectors
from mini_dataspace.app import create_app
from mini_dataspace.config import BASE_URLS, ROOT, Config
from mini_dataspace.transport import tls_context
from mini_dataspace.trust import TrustError


def test_three_connectors_start_with_verified_tls_and_no_public_triggers() -> None:
    with run_connectors():
        with httpx.Client(verify=tls_context(), timeout=5) as client:
            for member, base_url in BASE_URLS.items():
                response = client.get(f"{base_url}/health")
                assert response.status_code == 200
                assert response.json()["participant"] == member
                paths = ("/negotiate", "/transfer", "/transfers/request")
                for path in paths:
                    assert client.post(f"{base_url}{path}", json={}).status_code == 404

        with httpx.Client(verify=False, timeout=5) as client:
            assert client.get(f"{BASE_URLS['ngo']}/health").status_code == 200

        with httpx.Client(timeout=5) as client:
            with pytest.raises(httpx.ConnectError):
                client.get(f"{BASE_URLS['ngo']}/health")


def test_tampered_trust_list_prevents_startup(tmp_path) -> None:
    signed = json.loads((ROOT / "trust" / "participants.signed.json").read_text())
    signed["participants"][0]["baseUrl"] = "https://attacker.invalid"
    (tmp_path / "trust").mkdir()
    (tmp_path / "trust" / "participants.signed.json").write_text(json.dumps(signed))
    (tmp_path / "keys").mkdir()
    shutil.copy(ROOT / "keys" / "authority-public.pem", tmp_path / "keys")
    config = Config("ngo", tmp_path / "ngo.sqlite3", root=tmp_path)
    with pytest.raises(TrustError, match="signature"):
        create_app(config)
