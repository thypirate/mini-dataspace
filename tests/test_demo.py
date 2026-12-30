import asyncio
import secrets

import pytest
from support import signal_when_waiting

import demo
from mini_dataspace.security import JWTService

RESULT_LINES = (
    "university nest-totals: negotiation FINALIZED, transfer COMPLETED, read 200",
    "tours nest-totals: negotiation FINALIZED, transfer COMPLETED, read 200",
    "tours nest-locations: negotiation TERMINATED, no transfer",
    "university nest-locations: negotiation FINALIZED, transfer STARTED, "
    "read 200, then read 404 after the end date",
    "ngo log: event=data_read peer=university detail=policy expired",
    "university log: event=data_read peer=ngo detail=refused",
)


def audit_rows(database) -> list[tuple[str, str, str]]:
    with database.connect() as connection:
        return [
            (row["event"], row["peer"], row["detail"])
            for row in connection.execute("SELECT event, peer, detail FROM audit")
        ]


def test_demo_shows_the_story_and_hides_tokens(monkeypatch, capsys) -> None:
    issued: list[str] = []
    original_issue = JWTService.issue

    def recording_issue(self, audience, now=None):
        token = original_issue(self, audience, now)
        issued.append(token)
        return token

    monkeypatch.setattr(JWTService, "issue", recording_issue)

    data_tokens: list[str] = []
    original_token = secrets.token_urlsafe

    def recording_token(size=32):
        token = original_token(size)
        data_tokens.append(token)
        return token

    monkeypatch.setattr("mini_dataspace.transfer.secrets.token_urlsafe", recording_token)

    audits: dict[str, list[tuple[str, str, str]]] = {}
    original_story = demo.run_story

    async def capture_story(apps) -> None:
        await original_story(apps)
        audits.update(
            (member, audit_rows(app.state.database)) for member, app in apps.items()
        )

    monkeypatch.setattr(demo, "run_story", capture_story)

    demo.main()
    output = capsys.readouterr().out
    lines = output.splitlines()
    for line in RESULT_LINES:
        assert line in lines
    assert issued
    assert len(data_tokens) == 3
    for token in issued + data_tokens:
        assert token not in output

    ngo = audits["ngo"]
    assert ngo.count(("negotiation_state", "university", "FINALIZED")) == 2
    assert ngo.count(("negotiation_state", "tours", "FINALIZED")) == 1
    assert ("negotiation_refused", "tours", "Policy denied") in ngo
    assert ("negotiation_terminated", "tours", "TERMINATED") in ngo
    assert ngo.count(("data_read", "university", "allowed")) == 2
    assert ngo.count(("data_read", "tours", "allowed")) == 1
    assert ngo.count(("data_read", "university", "policy expired")) == 1

    university = audits["university"]
    assert university.count(("agreement_accepted", "ngo", "AGREED")) == 2
    assert university.count(("negotiation_finalized", "ngo", "FINALIZED")) == 2
    assert university.count(("data_read", "ngo", "allowed")) == 2
    assert university.count(("data_read", "ngo", "refused")) == 1

    tours = audits["tours"]
    assert tours.count(("agreement_accepted", "ngo", "AGREED")) == 1
    assert tours.count(("negotiation_finalized", "ngo", "FINALIZED")) == 1
    assert tours.count(("negotiation_terminated", "ngo", "TERMINATED")) == 1
    assert tours.count(("data_read", "ngo", "allowed")) == 1


def test_demo_waits_for_provider_termination_before_heading_4(
    monkeypatch, capsys
) -> None:
    original_story = demo.run_story

    async def delaying_story(apps) -> None:
        ngo = apps["ngo"]
        started = signal_when_waiting(ngo.state.database, "wait_for_terminal")
        transport = ngo.state.transport

        class HoldingTransport:
            async def post(self, url, body, token):
                status = await transport.post(url, body, token)
                if body["@type"] == "ContractNegotiationTerminationMessage":
                    await asyncio.to_thread(started.wait, 0.5)
                return status

        ngo.state.transport = HoldingTransport()
        await original_story(apps)

    monkeypatch.setattr(demo, "run_story", delaying_story)

    demo.main()
    lines = capsys.readouterr().out.splitlines()
    termination = next(
        index
        for index, line in enumerate(lines)
        if "ContractNegotiationTerminationMessage" in line
    )
    heading = lines.index(
        "4. Nest locations: the university reads once and keeps the transfer open"
    )
    assert termination < heading


def test_demo_fails_when_negotiation_accepts_everyone(monkeypatch, capsys) -> None:
    monkeypatch.setattr("mini_dataspace.negotiation.policy_allows", lambda *args: True)
    with pytest.raises(RuntimeError, match="tours locations negotiation terminated"):
        demo.main()


def test_demo_fails_when_read_ignores_end_date(monkeypatch, capsys) -> None:
    monkeypatch.setattr("mini_dataspace.transfer.policy_allows", lambda *args: True)
    with pytest.raises(RuntimeError, match="the read after the end date is denied"):
        demo.main()
