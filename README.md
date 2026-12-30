# mini-dataspace

[![Tests](https://github.com/thypirate/mini-dataspace/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/thypirate/mini-dataspace/actions/workflows/tests.yml)

This small dataspace runs on your computer. One organisation offers data. Two others find it and agree on terms by
machine. Access is refused when the terms don't fit.

I built it to learn about dataspaces and show their core ideas in readable Python. It is inspired by
[IDSA](https://internationaldataspaces.org/) and based on the
[Dataspace Protocol 2025-1](https://eclipse-dataspace-protocol-base.github.io/DataspaceProtocol/2025-1-err2/).
It is not certified or compliant.

It follows up my 2024 master's thesis on Gaia-X and energy dataspaces. I directed the design and reviews; AI
coding agents wrote most of the code.

## The story

A turtle conservation group has two datasets. The terms, not a person, decide who gets each dataset.

| Offer | Terms | University | Tour company |
|---|---|---|---|
| Nest totals | Any member | Accepted | Accepted |
| Nest locations | Research only, until 1 January 2030 | Accepted | **Refused** |

Exact nest locations could help people disturb the nests, so access to them has stricter terms. All three organisations
are fictional. The nest totals are real published counts. The nest locations are invented.

## How it works

Each organisation runs the same connector program with its own identity, keys and database.

```mermaid
sequenceDiagram
    participant C as University or tour company
    participant P as Turtle group
    C->>P: What do you offer?
    P-->>C: Catalog with terms
    C->>P: I request this offer
    alt Terms are met
        P->>C: Agreement
        C->>P: Agreement verified
        P->>C: Finalized
        C->>P: I request the data
        P->>C: Transfer started, with a short-lived data token
        C->>P: Read, with the token
        P-->>C: Data, if the terms still hold
    else Terms are not met
        P->>C: Terminated
    end
```

The provider checks the contract, terms and token again on every read. After the end date, it refuses the same
university.

Everything in the diagram travels over HTTPS. Each request, in either direction, carries a short-lived signed token
that works only once. The data token is separate: it lasts five minutes and can be used again until then. A connector
accepts messages only from organisations on its signed member list. It won't start if the list has changed.

## Try it

You need [uv](https://docs.astral.sh/uv/). If needed, uv installs Python 3.13. Ports 8001 to 8003 must be free.

```bash
git clone https://github.com/thypirate/mini-dataspace.git
cd mini-dataspace
uv sync
uv run python scripts/generate_local_material.py   # creates local demo keys and certificates
uv run python demo.py                              # shows the full story
uv run pytest                                      # checks the story, messages and refusals
```

The demo prints one line per message, then shows the results. Here is a shortened run:

```text
1. Discovery: each consumer reads the provider version and catalog
university -> ngo  Version document  200
university -> ngo  CatalogRequestMessage  200
tours -> ngo  Version document  200
tours -> ngo  CatalogRequestMessage  200
...
5. Move only the provider policy clock one second past the end date
university -> ngo  Data read  404

Results:
university nest-totals: negotiation FINALIZED, transfer COMPLETED, read 200
tours nest-totals: negotiation FINALIZED, transfer COMPLETED, read 200
tours nest-locations: negotiation TERMINATED, no transfer
university nest-locations: negotiation FINALIZED, transfer STARTED, read 200, then read 404 after the end date
ngo log: event=data_read peer=university detail=policy expired
university log: event=data_read peer=ngo detail=refused
```

## Dataspace ideas in the code

| Idea | What it means here | Where | Test |
|---|---|---|---|
| Sovereignty | The provider sets the terms | [catalog.py](mini_dataspace/catalog.py) | `tests/test_negotiation.py::test_three_finalized_pairs_and_only_tours_locations_terminated` |
| Trust | Every member and message is checked | [trust.py](mini_dataspace/trust.py), [security.py](mini_dataspace/security.py) | `tests/test_discovery_catalog.py::test_jwt_rejections_and_atomic_replay`, `tests/test_skeleton.py::test_tampered_trust_list_prevents_startup` |
| Discovery | A catalog lists the offers and their terms | [catalog.py](mini_dataspace/catalog.py), [app.py](mini_dataspace/app.py) | `tests/test_discovery_catalog.py::test_catalog_offers_and_errors_validate_offline` |
| Contract | Members agree on terms before data moves | [negotiation.py](mini_dataspace/negotiation.py) | `tests/test_negotiation.py::test_negotiation_faults_have_no_unauthorized_effect`, `tests/test_transfer.py::test_transfer_faults_ownership_and_audit` |
| Usage control | Terms are checked before agreement and on every read | [policy.py](mini_dataspace/policy.py), [transfer.py](mini_dataspace/transfer.py) | `tests/test_transfer.py::test_transfer_policy_and_token_clocks`, `tests/test_negotiation.py::test_three_finalized_pairs_and_only_tours_locations_terminated` |
| Direct exchange | Members exchange data directly, with no central platform | [transfer.py](mini_dataspace/transfer.py) | `tests/test_transfer.py::test_full_transfer_read_complete_and_terminate` |
| Accountability | Each side logs agreements, refusals and reads | [db.py](mini_dataspace/db.py) | `tests/test_demo.py::test_demo_shows_the_story_and_hides_tokens` |

## Limits

- **A contract can't control copies.** Once someone has downloaded data, the terms are a promise, not a lock.
- **Purpose is approved, not observed.** The member list says who may use data for research. The code can't see
  what they do with it.
- **Only part of the protocol is covered.** There are no counter-offers and no suspended transfers.
- **A repeated transfer request is refused.** A second request with the same consumer process ID from the same member gets 400, not a second grant.
- **A lost last confirmation stops the transfer.** If the provider does not get the final negotiation confirmation, it refuses the transfer request.
- **Both sides can end a transfer at the same moment.** They can record different end states, but reading stops.
- **The tests repair two official schemas.** The transfer termination and transfer error schemas each contain a broken
  reference. The tests fix it in memory. The files in `schemas/` are unchanged.
- **It is a local demo.** Don't use its keys, certificates or member list for anything real.

A production dataspace would add:

| | This demo | A production dataspace |
|---|---|---|
| Identity | Local signed member list | Verified legal identities |
| Keys | Local Ed25519 keys in ignored files | Managed keys with rotation |
| Protocol coverage | Part of Dataspace Protocol 2025-1: discovery, catalog, negotiation, pull transfer | A tested connector such as [Eclipse Dataspace Components](https://github.com/eclipse-edc/Connector) |
| Policies | One "use" permission, purpose and end date, checked on every read | More policy types and enforcement |
| Operation | One process on one computer | Long-running services, monitoring and support |

## Licence

The code is under the [MIT licence](LICENSE). The official protocol schemas in [schemas/](schemas/) keep their own
[Apache 2.0 licence](schemas/LICENSE).

The MIT licence does not cover the nest totals in [data/nest_totals.json](data/nest_totals.json). They come from the
Turtle Foundation annual reports, and from TAOLA+ via the Lusa news agency (Expresso das Ilhas, 17 April 2024), through the
[Cabo Verde biodiversity API](https://nosbiodiv.cv). The sources list no licence. Ask them before reusing the figures.
None of these organisations takes part in this project.
