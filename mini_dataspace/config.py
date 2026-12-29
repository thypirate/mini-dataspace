from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASE_URLS = {
    "ngo": "https://localhost:8001",
    "university": "https://localhost:8002",
    "tours": "https://localhost:8003",
}


@dataclass(frozen=True)
class Config:
    participant_id: str
    database_path: Path
    root: Path = ROOT

    @property
    def base_url(self) -> str:
        return BASE_URLS[self.participant_id]

    @property
    def private_key_path(self) -> Path:
        return self.root / "keys" / f"{self.participant_id}.pem"

    @property
    def trust_path(self) -> Path:
        return self.root / "trust" / "participants.signed.json"

    @property
    def authority_key_path(self) -> Path:
        return self.root / "keys" / "authority-public.pem"
