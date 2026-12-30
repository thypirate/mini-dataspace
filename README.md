# mini-dataspace

A small dataspace you can run on your own computer. Three organisations find each other's data, agree on
terms by machine, and refuse access when the terms don't fit.

I built it to learn how dataspaces work and to show the core ideas in readable Python. It is inspired by
[IDSA](https://internationaldataspaces.org/) and based on the
[Dataspace Protocol 2025-1](https://eclipse-dataspace-protocol-base.github.io/DataspaceProtocol/2025-1-err2/).
It is not certified or compliant.

> **Work in progress.** Discovery, the catalog, contract negotiation and data transfer work, including how they handle
> bad or lost messages. The one-command demo of the full story is the last step.

## The story

A turtle conservation group has two datasets. The terms decide who gets each one, not a person.

| Offer | Terms | University | Tour company |
|---|---|---|---|
| Nest totals | Any member | Accepted | Accepted |
| Nest locations | Research only, until 1 January 2030 | Accepted | **Refused** |

Exact nest locations could help people disturb the nests, so they get stricter terms. All three organisations
are fictional. The nest totals are real published counts. The nest locations are invented.

## How it works

Each organisation runs its own connector: the same program with a different identity, keys and database.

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

The provider checks the contract, the terms and the token again on every read. Once the end date passes, the same
university is refused.

Every message in the diagram travels over HTTPS with a short-lived signed token that works only once. A connector
accepts messages only from organisations on a signed member list, and won't start if that list has been changed.

## Try it

You need [uv](https://docs.astral.sh/uv/). It installs Python 3.13 if you don't have it. Ports 8001 to 8003 must be free.

```bash
git clone https://github.com/thypirate/mini-dataspace.git
cd mini-dataspace
uv sync
uv run python scripts/generate_local_material.py   # creates local demo keys and certificates
uv run python demo.py                              # starts the three connectors and checks HTTPS
uv run pytest                                      # runs the negotiations and transfers, including the refusals
```

The demo only starts the connectors for now. To see the full story, read
[tests/test_negotiation.py](tests/test_negotiation.py) and [tests/test_transfer.py](tests/test_transfer.py).

## Dataspace ideas in the code

| Idea | What it means here | Where | Status |
|---|---|---|---|
| Sovereignty | The provider sets the terms | [catalog.py](mini_dataspace/catalog.py) | Built |
| Trust | Every member and message is checked | [trust.py](mini_dataspace/trust.py), [security.py](mini_dataspace/security.py) | Built |
| Discovery | A catalog lists the offers and their terms | [catalog.py](mini_dataspace/catalog.py), [app.py](mini_dataspace/app.py) | Built |
| Contract | Terms are agreed before any data moves | [negotiation.py](mini_dataspace/negotiation.py) | Built |
| Usage control | Terms are checked before agreeing, and again on every read | [policy.py](mini_dataspace/policy.py), [transfer.py](mini_dataspace/transfer.py) | Built |
| Direct exchange | Data goes from member to member, with no central platform | [transfer.py](mini_dataspace/transfer.py) | Built |
| Accountability | Each side logs what was agreed, refused and read | [db.py](mini_dataspace/db.py) | Built |

## Limits

- **A contract can't control copies.** Once someone has downloaded data, the terms are a promise, not a lock.
- **Purpose is approved, not observed.** The member list says who may use data for research. The code can't see
  what they do with it.
- **Only part of the protocol is covered.** There are no counter-offers and no suspended transfers.
- **A repeated transfer request is refused.** A second request with the same consumer process ID from the same member gets 400, not a second grant.
- **A lost last confirmation stops the transfer.** If the provider does not get the final negotiation confirmation, it refuses the transfer request.
- **Both sides can end a transfer at the same moment.** They can record different end states, but reading stops.
- **It is a local demo.** Don't use its keys, certificates or member list for anything real.

A production dataspace would add verified legal identities, managed keys and a tested connector such as
[Eclipse Dataspace Components](https://github.com/eclipse-edc/Connector).

## Next

Extend the demo so one command tells the whole story, ending with access stopping when the contract does.

## Licence

The code is under the [MIT licence](LICENSE). The official protocol schemas in [schemas/](schemas/) keep their own
[Apache 2.0 licence](schemas/LICENSE).

The MIT licence does not cover the nest totals in [data/nest_totals.json](data/nest_totals.json). They come from the
Turtle Foundation annual reports, and from TAOLA+ via the Lusa news agency (Expresso das Ilhas, 17 April 2024), through the
[Cabo Verde biodiversity API](https://nosbiodiv.cv). The sources state no licence, so ask them before you reuse the figures.
None of these organisations takes part in this project.
